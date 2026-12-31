use super::StreamSenderExt;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
#[cfg(test)]
use std::time::SystemTime;
use std::time::{Duration, Instant};

use super::ContinuationOwner;
use crate::anthropic::sse::{encode_sse_event, parse_sse_events};
use crate::config;
use crate::logging::create_logger;
use crate::provider::RequestContext;
use crate::retry::{compute_backoff_delay, should_retry_status, sleep};
use crate::traffic::TrafficCapture;

use super::auth::constants::{CODEX_API_ENDPOINT, ORIGINATOR, RESPONSES_LITE_ORIGINATOR};
use super::auth::manager::CodexAuthManager;
use super::auth::token_store::{DefaultCodexAuthStore, StoredAuth, file_store};
use super::events::BufferedOutputGuard;
pub use super::events::{CodexLimitWindow, CodexUsageLimit};
use super::performance;
use super::search::{SearchRequest, SearchResponse};
use super::translate::request::ResponsesRequest;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct CodexError {
    pub status: u16,
    pub message: String,
    pub detail: Option<String>,
    pub retry_after: Option<String>,
    pub usage_limit: Option<Box<CodexUsageLimit>>,
    pub origin: CodexErrorOrigin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexErrorOrigin {
    Http,
    WebSocket,
    WebSocketHandshake,
    Auth,
    BufferedHttp,
    BufferedWebSocket,
    /// A local guard rejected upstream structure; 502 without transparent retry.
    HttpProtocol,
    WebSocketProtocol,
}

impl CodexErrorOrigin {
    pub(crate) fn is_protocol_rejection(self) -> bool {
        matches!(self, Self::HttpProtocol | Self::WebSocketProtocol)
    }
}

impl CodexError {
    pub fn new(status: u16, message: String) -> Self {
        Self {
            status,
            message,
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        }
    }
}

impl std::fmt::Display for CodexError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Codex error {}: {}", self.status, self.message)
    }
}

#[derive(Debug)]
pub struct CodexHeaderTimeoutError {
    pub timeout_ms: u64,
}

impl std::fmt::Display for CodexHeaderTimeoutError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Timed out waiting {}ms for Codex response headers",
            self.timeout_ms
        )
    }
}

#[derive(Debug)]
pub struct CodexTransportError {
    pub message: String,
}

impl std::fmt::Display for CodexTransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Codex transport error: {}", self.message)
    }
}

// ---------------------------------------------------------------------------
// Header builder
// ---------------------------------------------------------------------------

fn default_user_agent(use_responses_lite: bool) -> String {
    if use_responses_lite {
        RESPONSES_LITE_ORIGINATOR.to_string()
    } else {
        format!("claude-code-proxy/{}", env!("CARGO_PKG_VERSION"))
    }
}

/// Build Responses headers using the request context's session ID.
///
/// # Errors
/// Returns an error if authentication, session, or configuration values are
/// invalid HTTP header values.
pub fn build_codex_headers(
    auth: &StoredAuth,
    ctx: &RequestContext,
    use_responses_lite: bool,
) -> Result<http::HeaderMap, CodexError> {
    build_codex_headers_for_session(auth, ctx.session_id.as_deref(), use_responses_lite)
}

fn build_codex_headers_for_session(
    auth: &StoredAuth,
    session_id: Option<&str>,
    use_responses_lite: bool,
) -> Result<http::HeaderMap, CodexError> {
    let mut headers = http::HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        header_value("content-type", "application/json")?,
    );
    headers.insert(
        http::header::ACCEPT,
        header_value("accept", "text/event-stream")?,
    );
    let bearer = format!("Bearer {}", auth.access);
    headers.insert(
        http::header::AUTHORIZATION,
        header_value("authorization", &bearer)?,
    );
    let originator = if use_responses_lite {
        RESPONSES_LITE_ORIGINATOR.to_string()
    } else {
        config::codex_originator(ORIGINATOR)
    };
    headers.insert("originator", header_value("originator", &originator)?);
    headers.insert(
        "openai-beta",
        header_value("openai-beta", "responses=experimental")?,
    );
    headers.insert(
        "x-codex-beta-features",
        header_value("x-codex-beta-features", "remote_compaction_v2")?,
    );
    if use_responses_lite {
        headers.insert(
            "x-openai-internal-codex-responses-lite",
            header_value("x-openai-internal-codex-responses-lite", "true")?,
        );
    }
    if let Some(ref account_id) = auth.account_id {
        headers.insert(
            "ChatGPT-Account-Id",
            header_value("ChatGPT-Account-Id", account_id)?,
        );
    }
    if let Some(session_id) = session_id {
        // Match the official Codex Responses session header.
        headers.insert("session-id", header_value("session-id", session_id)?);
        headers.insert(
            "x-client-request-id",
            header_value("x-client-request-id", session_id)?,
        );
        let window_id = format!("{session_id}:0");
        headers.insert(
            "x-codex-window-id",
            header_value("x-codex-window-id", &window_id)?,
        );
    }
    let user_agent = config::codex_user_agent(&default_user_agent(use_responses_lite));
    if !user_agent.is_empty() {
        headers.insert(
            http::header::USER_AGENT,
            header_value("user-agent", &user_agent)?,
        );
    }
    Ok(headers)
}

pub fn build_native_codex_headers(
    auth: &StoredAuth,
    ctx: &RequestContext,
    use_responses_lite: bool,
    stream: bool,
) -> Result<http::HeaderMap, CodexError> {
    let mut headers = build_codex_headers(auth, ctx, use_responses_lite)?;
    headers.insert(
        http::header::ACCEPT,
        header_value(
            "accept",
            if stream {
                "text/event-stream"
            } else {
                "application/json"
            },
        )?,
    );
    Ok(headers)
}

/// Build the standalone search headers using the context's session ID, if any.
///
/// # Errors
/// Returns an error if any header value is invalid.
pub fn build_codex_search_headers(
    auth: &StoredAuth,
    ctx: &RequestContext,
) -> Result<http::HeaderMap, CodexError> {
    build_codex_search_headers_for_session(auth, ctx.session_id.as_deref())
}

fn build_codex_search_headers_for_session(
    auth: &StoredAuth,
    session_id: Option<&str>,
) -> Result<http::HeaderMap, CodexError> {
    let mut headers = build_codex_headers_for_session(auth, session_id, false)?;
    headers.insert(
        http::header::ACCEPT,
        header_value("accept", "application/json")?,
    );
    let originator = config::codex_originator(RESPONSES_LITE_ORIGINATOR);
    headers.insert("originator", header_value("originator", &originator)?);
    let user_agent = config::codex_user_agent(RESPONSES_LITE_ORIGINATOR);
    if !user_agent.is_empty() {
        headers.insert(
            http::header::USER_AGENT,
            header_value("user-agent", &user_agent)?,
        );
    }
    Ok(headers)
}

pub fn build_codex_image_headers(
    auth: &StoredAuth,
    ctx: &RequestContext,
) -> Result<http::HeaderMap, CodexError> {
    let mut headers = http::HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        header_value("content-type", "application/json")?,
    );
    headers.insert(
        http::header::ACCEPT,
        header_value("accept", "application/json")?,
    );
    headers.insert(
        http::header::AUTHORIZATION,
        header_value("authorization", &format!("Bearer {}", auth.access))?,
    );
    headers.insert(
        "originator",
        header_value("originator", &config::codex_originator(ORIGINATOR))?,
    );
    if let Some(account_id) = auth.account_id.as_deref() {
        headers.insert(
            "ChatGPT-Account-Id",
            header_value("ChatGPT-Account-Id", account_id)?,
        );
    }
    if let Some(session_id) = ctx.session_id.as_deref() {
        headers.insert(
            "x-client-request-id",
            header_value("x-client-request-id", session_id)?,
        );
    }
    let user_agent = config::codex_user_agent(&default_user_agent(false));
    if !user_agent.is_empty() {
        headers.insert(
            http::header::USER_AGENT,
            header_value("user-agent", &user_agent)?,
        );
    }
    Ok(headers)
}

pub fn build_codex_transcription_headers(
    auth: &StoredAuth,
    ctx: &RequestContext,
) -> Result<http::HeaderMap, CodexError> {
    let mut headers = http::HeaderMap::new();
    headers.insert(
        http::header::ACCEPT,
        header_value("accept", "application/json")?,
    );
    headers.insert(
        http::header::AUTHORIZATION,
        header_value("authorization", &format!("Bearer {}", auth.access))?,
    );
    headers.insert("originator", header_value("originator", "Codex Desktop")?);
    if let Some(account_id) = auth.account_id.as_deref() {
        headers.insert(
            "ChatGPT-Account-Id",
            header_value("ChatGPT-Account-Id", account_id)?,
        );
    }
    if let Some(session_id) = ctx.session_id.as_deref() {
        headers.insert(
            "x-client-request-id",
            header_value("x-client-request-id", session_id)?,
        );
    }
    let user_agent = config::codex_user_agent(&default_user_agent(false));
    if !user_agent.is_empty() {
        headers.insert(
            http::header::USER_AGENT,
            header_value("user-agent", &user_agent)?,
        );
    }
    Ok(headers)
}

fn header_value(name: &str, value: &str) -> Result<http::HeaderValue, CodexError> {
    http::HeaderValue::from_str(value).map_err(|e| CodexError {
        status: 500,
        message: format!("Failed to parse {name} header"),
        detail: Some(e.to_string()),
        retry_after: None,
        usage_limit: None,
        origin: CodexErrorOrigin::Http,
    })
}

fn search_endpoint(base_url: &str) -> String {
    let base_url = base_url.trim_end_matches('/');
    match base_url.strip_suffix("/responses") {
        Some(api_root) => format!("{api_root}/alpha/search"),
        None => format!("{base_url}/alpha/search"),
    }
}

// ---------------------------------------------------------------------------
// WebSocket request shaping
// ---------------------------------------------------------------------------

pub fn build_websocket_request(
    body: &ResponsesRequest,
    continuation: Option<&super::continuation::ContinuationCandidate>,
) -> serde_json::Value {
    let input = continuation
        .and_then(|candidate| candidate.input_delta.as_deref())
        .unwrap_or(&body.input);
    let previous_response_id =
        continuation.and_then(|candidate| candidate.previous_response_id.as_deref());
    serde_json::to_value(body.wire(input, false, previous_response_id))
        .expect("wire request serializes")
}

// ---------------------------------------------------------------------------
// Response
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActualTransport {
    Http,
    WebSocket,
}

pub struct CodexResponse {
    pub body: Vec<u8>,
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub transport: ActualTransport,
}

pub type CodexHttpEventReceiver =
    tokio::sync::mpsc::Receiver<Result<serde_json::Value, CodexError>>;

const MAX_HTTP_SSE_FRAME_BYTES: usize = 8 * 1024 * 1024;

#[derive(Default)]
pub(super) struct HttpSseDecoder {
    frame: Vec<u8>,
    line_start: usize,
    skip_lf: bool,
    empty_data: HttpSseEmptyData,
    pub(super) pending_error: Option<CodexError>,
}

#[derive(Default, Clone, Copy)]
enum HttpSseEmptyData {
    #[default]
    Reject,
    IgnoreEmpty,
    IgnoreWhitespace,
}

pub(super) struct DecodedHttpSseEvent {
    event: Option<String>,
    pub(super) payload: Option<serde_json::Value>,
}

/// Observe buffered HTTP bodies incrementally, without changing their wire
/// validation or retaining an extra body. A decode failure stops observation
/// only; the owning protocol still handles its own response bytes as before.
pub(super) struct HttpQuotaObserver(Option<HttpSseDecoder>);

impl HttpQuotaObserver {
    pub(super) fn new() -> Self {
        Self(Some(HttpSseDecoder::for_buffered_body()))
    }

    fn for_buffered_messages() -> Self {
        Self(Some(HttpSseDecoder::ignoring_whitespace_data()))
    }

    pub(super) fn observe(&mut self, chunk: &[u8]) {
        self.observe_with(chunk, |_| {});
    }

    fn observe_with(&mut self, chunk: &[u8], mut on_event: impl FnMut(&serde_json::Value)) {
        let Some(decoder) = self.0.as_mut() else {
            return;
        };
        let result = decoder.push(chunk);
        if let Ok(events) = &result {
            record_http_quota_events(events);
            for event in events {
                if let Some(payload) = event.payload.as_ref() {
                    on_event(payload);
                }
            }
        }
        if result.is_err() || decoder.pending_error.is_some() {
            self.0 = None;
        }
    }
}

fn record_http_quota_events(events: &[DecodedHttpSseEvent]) {
    for payload in events.iter().filter_map(|event| event.payload.as_ref()) {
        super::rate_limits::record_event(payload);
    }
}

#[derive(Default, PartialEq, Eq)]
enum HttpReplayEvidence {
    #[default]
    Precommit,
    Committed,
    ObservationLost,
}

#[derive(Default)]
struct BufferedHttpEvidence {
    for_messages: bool,
    replay: HttpReplayEvidence,
    terminal: Option<BufferedHttpTerminal>,
}

// Only the first fully framed terminal selects the upstream outcome. The
// remaining body can veto replay or invalidate success, but not replace a failure.
enum BufferedHttpTerminal {
    Success,
    Failure(CodexRequestFailure),
}

struct HttpEventStreamState {
    resp: reqwest::Response,
    response_headers: Vec<(String, String)>,
    started_at: Instant,
    body_json: String,
    auth: StoredAuth,
    auth_refresh_attempted: bool,
    use_responses_lite: bool,
    retries: u32,
}

#[cfg(test)]
tokio::task_local! {
    static HTTP_READER_COMPLETION: std::cell::Cell<Option<tokio::sync::oneshot::Sender<()>>>;
}

impl HttpSseDecoder {
    fn for_buffered_body() -> Self {
        Self {
            empty_data: HttpSseEmptyData::IgnoreEmpty,
            ..Self::default()
        }
    }

    fn ignoring_whitespace_data() -> Self {
        Self {
            empty_data: HttpSseEmptyData::IgnoreWhitespace,
            ..Self::default()
        }
    }

    pub(super) fn push(&mut self, input: &[u8]) -> Result<Vec<DecodedHttpSseEvent>, CodexError> {
        let mut events = Vec::new();
        if let Err(error) = self.visit(input, |event| {
            events.push(event);
            ControlFlow::<()>::Continue(())
        }) {
            if events.is_empty() {
                return Err(error);
            }
            // Preserve event order across a network chunk: deliver the
            // decoded semantic prefix before its subsequent decode error.
            self.pending_error = Some(error);
        }
        Ok(events)
    }

    /// Deliver complete frames in order without collecting a batch. A caller
    /// that has reached its terminal event can stop before decoding the tail.
    pub(super) fn visit<B>(
        &mut self,
        input: &[u8],
        mut on_event: impl FnMut(DecodedHttpSseEvent) -> ControlFlow<B>,
    ) -> Result<ControlFlow<B>, CodexError> {
        for &byte in input {
            if self.skip_lf {
                self.skip_lf = false;
                if byte == b'\n' {
                    continue;
                }
            }
            let event = match byte {
                b'\n' => self.end_line()?,
                b'\r' => {
                    self.skip_lf = true;
                    self.end_line()?
                }
                _ => {
                    self.push_byte(byte)?;
                    continue;
                }
            };
            if let Some(event) = event
                && let ControlFlow::Break(value) = on_event(event)
            {
                return Ok(ControlFlow::Break(value));
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    pub(super) fn finish(&self) -> Result<(), CodexError> {
        if self.frame.is_empty() {
            Ok(())
        } else {
            Err(http_sse_error(
                "Codex SSE stream ended with an incomplete frame",
            ))
        }
    }

    fn has_unfinished_data(&self) -> bool {
        self.frame.split(|&byte| byte == b'\n').any(|line| {
            line.strip_prefix(b"data:")
                .is_some_and(|data| !data.iter().all(u8::is_ascii_whitespace))
        })
    }

    fn push_byte(&mut self, byte: u8) -> Result<(), CodexError> {
        if self.frame.len() >= MAX_HTTP_SSE_FRAME_BYTES {
            return Err(http_sse_error("Codex SSE frame exceeds the size limit"));
        }
        self.frame.push(byte);
        Ok(())
    }

    fn end_line(&mut self) -> Result<Option<DecodedHttpSseEvent>, CodexError> {
        if self.frame.len() == self.line_start {
            let event = if self.frame.is_empty() {
                None
            } else {
                decode_http_sse_frame(&self.frame, self.empty_data)?
            };
            self.frame.clear();
            self.line_start = 0;
            return Ok(event);
        }
        self.push_byte(b'\n')?;
        self.line_start = self.frame.len();
        Ok(None)
    }
}

fn decode_http_sse_frame(
    frame: &[u8],
    empty_data: HttpSseEmptyData,
) -> Result<Option<DecodedHttpSseEvent>, CodexError> {
    let frame = std::str::from_utf8(frame)
        .map_err(|_| http_sse_error("Codex SSE frame contains invalid UTF-8"))?;
    let mut event = None;
    let mut data = Vec::new();
    // The diagnostic visitor borrows wire bytes rather than normalizing them.
    for line in frame.split(['\r', '\n']) {
        if line.starts_with(':') {
            continue;
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "event" => event = Some(value.to_owned()),
            "data" => data.push(value),
            _ => {}
        }
    }
    if data.is_empty() {
        return Ok(None);
    }
    let data = data.join("\n");
    if match empty_data {
        HttpSseEmptyData::Reject => false,
        HttpSseEmptyData::IgnoreEmpty => data.is_empty(),
        HttpSseEmptyData::IgnoreWhitespace => data.trim().is_empty(),
    } {
        return Ok(None);
    }
    if data == "[DONE]" {
        return Ok(Some(DecodedHttpSseEvent {
            event,
            payload: None,
        }));
    }
    let payload = serde_json::from_str(&data)
        .map_err(|_| http_sse_error("Codex SSE frame contains invalid JSON"))?;
    Ok(Some(DecodedHttpSseEvent {
        event,
        payload: Some(payload),
    }))
}

fn http_sse_error(message: &str) -> CodexError {
    CodexError {
        status: 0,
        message: message.to_string(),
        detail: Some("http_response_sse".to_string()),
        retry_after: None,
        usage_limit: None,
        origin: CodexErrorOrigin::Http,
    }
}

pub(crate) struct OwnerAwareCodexResponse {
    response: CodexResponse,
    pub(crate) socket_id: Option<u64>,
    pub(crate) had_intervening_failure: bool,
    pub(crate) empty_completion_replay_allowed: bool,
}

impl OwnerAwareCodexResponse {
    pub(crate) fn new(response: CodexResponse, socket_id: Option<u64>) -> Self {
        Self {
            response,
            socket_id,
            had_intervening_failure: false,
            empty_completion_replay_allowed: true,
        }
    }

    pub(crate) fn with_intervening_failure(mut self, failure: bool) -> Self {
        self.had_intervening_failure |= failure;
        self
    }

    fn into_response(self) -> CodexResponse {
        self.response
    }
}

impl std::ops::Deref for OwnerAwareCodexResponse {
    type Target = CodexResponse;

    fn deref(&self) -> &Self::Target {
        &self.response
    }
}

/// Internal classification survives retry decisions without changing the
/// public CodexError construction surface.
struct CodexRequestFailure {
    error: CodexError,
    retryable: bool,
}

impl From<CodexError> for CodexRequestFailure {
    fn from(error: CodexError) -> Self {
        let retryable = retryable_http_stream_error(&error);
        Self { error, retryable }
    }
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

const MAX_BUFFERED_TRANSPORT_RETRIES: u32 = 3;
const MAX_BUFFERED_TRANSPORT_ATTEMPTS: u32 = MAX_BUFFERED_TRANSPORT_RETRIES + 1;
const MAX_HTTP_ERROR_BODY_BYTES: usize = 64 * 1024;
const HTTP_RESPONSE_BODY_IDLE_TIMEOUT_MS: u64 = 300_000;
const MESSAGES_RESPONSE_IDLE_TIMEOUT_MS: u64 = 7 * 60 * 1000;
const COMPACT_RESPONSE_IDLE_TIMEOUT_MS: u64 = 20 * 60 * 1000;
const IMAGE_HEADER_TIMEOUT_MS: u64 = 300_000;
/// Marks the error raised when the wait for the Codex response headers runs
/// out, so the retry classifiers can tell it apart from a transport failure.
const HTTP_RESPONSE_HEADERS_DETAIL: &str = "http_response_headers";
const HTTP_PROXY_AUTH_REQUIRED_DETAIL: &str = "http_proxy_auth_required";

#[derive(Clone, Default)]
pub(super) struct ProxyEnvironment {
    http_proxy: Option<String>,
    https_proxy: Option<String>,
    all_proxy: Option<String>,
    no_proxy: Option<String>,
}

/// Pick one route per destination scheme, before either transport matches a
/// URL or attaches proxy credentials. A wildcard list entry also matches IPs.
pub(super) fn selected_proxy_urls<'a>(
    http: Option<&'a str>,
    https: Option<&'a str>,
    all: Option<&'a str>,
    no_proxy: Option<&str>,
) -> (Option<&'a str>, Option<&'a str>) {
    if no_proxy.is_some_and(|list| list.split(',').any(|entry| entry.trim() == "*")) {
        return (None, None);
    }
    (http.or(all), https.or(all))
}

impl ProxyEnvironment {
    fn from_env() -> Self {
        Self::try_from_env().unwrap_or_else(|error| panic!("{error}"))
    }

    pub(super) fn try_from_env() -> anyhow::Result<Self> {
        Self::from_lookup(|name| std::env::var_os(name))
            .map_err(|name| anyhow::anyhow!("invalid {name} proxy URL"))
    }

    fn from_lookup(
        lookup: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> Result<Self, &'static str> {
        if lookup("REQUEST_METHOD").is_some() {
            return Ok(Self::default());
        }
        let no_proxy = ["NO_PROXY", "no_proxy"]
            .into_iter()
            .find_map(|name| lookup(name).and_then(|value| value.into_string().ok()));
        Ok(Self {
            http_proxy: proxy_env_value(&lookup, "HTTP_PROXY", "http_proxy")?,
            https_proxy: proxy_env_value(&lookup, "HTTPS_PROXY", "https_proxy")?,
            all_proxy: proxy_env_value(&lookup, "ALL_PROXY", "all_proxy")?,
            no_proxy,
        })
    }

    fn websocket_proxy_config(&self) -> super::websocket::WebSocketProxyConfig {
        super::websocket::WebSocketProxyConfig::new(
            self.http_proxy.as_deref(),
            self.https_proxy.as_deref(),
            self.all_proxy.as_deref(),
            self.no_proxy.as_deref(),
        )
    }

    fn reqwest_rules(&self) -> impl Iterator<Item = reqwest::Proxy> {
        let (http, https) = selected_proxy_urls(
            self.http_proxy.as_deref(),
            self.https_proxy.as_deref(),
            self.all_proxy.as_deref(),
            self.no_proxy.as_deref(),
        );
        let no_proxy = self
            .no_proxy
            .as_deref()
            .and_then(reqwest::NoProxy::from_string);
        [
            http.map(|url| reqwest::Proxy::http(url).expect("validated HTTP proxy URL")),
            https.map(|url| reqwest::Proxy::https(url).expect("validated HTTPS proxy URL")),
        ]
        .into_iter()
        .flatten()
        .map(move |proxy| proxy.no_proxy(no_proxy.clone()))
    }

    pub(super) fn apply(&self, builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        self.reqwest_rules()
            .fold(builder.no_proxy(), reqwest::ClientBuilder::proxy)
    }

    pub(super) fn apply_blocking(
        &self,
        builder: reqwest::blocking::ClientBuilder,
    ) -> reqwest::blocking::ClientBuilder {
        self.reqwest_rules()
            .fold(builder.no_proxy(), reqwest::blocking::ClientBuilder::proxy)
    }
}

/// Validate Codex proxy configuration without building a transport or opening connections.
pub fn validate_proxy_environment() -> anyhow::Result<()> {
    ProxyEnvironment::try_from_env().map(|_| ())
}

fn native_http_client(proxy_environment: &ProxyEnvironment) -> reqwest::Client {
    proxy_environment
        .apply(
            reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(15))
                .redirect(reqwest::redirect::Policy::none()),
        )
        .build()
        .expect("failed to create native Responses HTTP client")
}

fn proxy_env_value(
    lookup: impl Fn(&str) -> Option<std::ffi::OsString>,
    uppercase: &'static str,
    lowercase: &'static str,
) -> Result<Option<String>, &'static str> {
    let Some(raw) = lookup(uppercase).or_else(|| lookup(lowercase)) else {
        return Ok(None);
    };
    let raw = raw.into_string().map_err(|_| uppercase)?;
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(None);
    }
    normalize_proxy_url(raw).map(Some).ok_or(uppercase)
}

fn normalize_proxy_url(raw: &str) -> Option<String> {
    let candidate = if raw.contains("://") {
        raw.to_string()
    } else {
        format!("http://{raw}")
    };
    let parsed = url::Url::parse(&candidate).ok()?;
    if !matches!(
        parsed.scheme(),
        "http" | "https" | "socks4" | "socks4a" | "socks5" | "socks5h"
    ) || parsed.host_str().is_none()
        || matches!(parsed.scheme(), "socks4" | "socks4a")
            && (!parsed.username().is_empty() || parsed.password().is_some())
    {
        return None;
    }
    // Both transports use an http::Uri-based matcher. Reject settings it
    // cannot represent rather than accepting a URL that would route direct.
    let normalized = parsed.to_string();
    normalized.parse::<http::Uri>().ok()?.authority()?;
    Some(normalized)
}

fn websocket_http_client(proxy_environment: &ProxyEnvironment) -> reqwest::Client {
    let tls_config = super::websocket::websocket_tls_config();
    proxy_environment
        .apply(
            reqwest::Client::builder()
                .http1_only()
                .redirect(reqwest::redirect::Policy::none())
                .use_preconfigured_tls((*tls_config).clone()),
        )
        .build()
        .expect("failed to create Codex WebSocket HTTP client")
}

fn custom_client_auto_http_fallback_enabled(
    base_url: &str,
    proxy_config: &super::websocket::WebSocketProxyConfig,
) -> bool {
    let Ok(websocket_url) = super::websocket::to_websocket_url(base_url) else {
        return false;
    };
    !proxy_config.uses_proxy_for(&websocket_url)
}

#[cfg(test)]
fn test_native_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
        .expect("failed to create test native Responses HTTP client")
}

#[cfg(test)]
fn test_websocket_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .http1_only()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
        .expect("failed to create test WebSocket HTTP client")
}

#[derive(Clone, Copy)]
enum LiveWebSocketConsumer {
    Raw,
    Messages,
}

#[cfg(test)]
struct LiveSocketIdHandoff {
    ready: tokio::sync::oneshot::Sender<u64>,
    resume: tokio::sync::oneshot::Receiver<Option<super::websocket::CodexWebSocketEventStream>>,
    finished: tokio::sync::oneshot::Sender<()>,
}

#[derive(Clone)]
pub struct CodexHttpClient {
    client: reqwest::Client,
    native_client: reqwest::Client,
    websocket_client: reqwest::Client,
    websocket_proxy_config: Arc<super::websocket::WebSocketProxyConfig>,
    auto_http_fallback_enabled: bool,
    websocket_reuse: bool,
    early_reasoning: bool,
    auth_manager: Arc<CodexAuthManager<DefaultCodexAuthStore>>,
    // Present only on the client for one Messages/Auto request. Bind the
    // first usable login before sending, including attempts without a 401.
    request_retry_auth: Option<Arc<Mutex<Option<StoredAuth>>>>,
    base_url: String,
    header_timeout_ms: u64,
    body_idle_timeout_ms: u64,
    websocket_idle_timeout_ms: u64,
    #[cfg(test)]
    live_socket_id_handoff: Arc<Mutex<Option<LiveSocketIdHandoff>>>,
}

impl Default for CodexHttpClient {
    fn default() -> Self {
        Self::new()
    }
}

struct BoundUpgradeHeaders<'a> {
    client: &'a CodexHttpClient,
    auth: &'a mut StoredAuth,
    ctx: &'a RequestContext,
    use_responses_lite: bool,
    live_consumer: Option<&'a super::websocket::EventSender>,
}

impl super::websocket::UpgradeHeaders for BoundUpgradeHeaders<'_> {
    async fn current_headers(&mut self) -> Result<http::HeaderMap, CodexError> {
        let current = self.client.auth_for_retry(self.auth).await?;
        // The read can become ready in the same poll that follows a pending
        // `closed()` check. Do not admit an Upgrade if the consumer has left.
        if self.live_consumer.is_some_and(|tx| tx.is_closed()) {
            return Err(auth_refresh_error(anyhow::anyhow!(
                "Consumer closed during WebSocket auth preflight"
            )));
        }
        let headers = build_codex_headers(&current, self.ctx, self.use_responses_lite)?;
        // If the server rejects this Upgrade with 401, refresh the record
        // that was actually used, not the snapshot taken before admission.
        *self.auth = current;
        Ok(super::websocket::codex_websocket_headers(&headers))
    }
}

impl CodexHttpClient {
    /// Messages can publish a thinking block before its summary; that start
    /// closes the same retry window as a visible tool start. Raw APIs opt out.
    pub(crate) fn with_early_reasoning(mut self) -> Self {
        self.early_reasoning = true;
        self
    }

    pub fn new() -> Self {
        let timeout_ms = config::codex_header_timeout_ms();
        let proxy_environment = ProxyEnvironment::from_env();
        Self {
            client: proxy_environment
                .apply(reqwest::Client::builder().connect_timeout(Duration::from_secs(15)))
                .build()
                .expect("failed to create HTTP client"),
            native_client: native_http_client(&proxy_environment),
            websocket_client: websocket_http_client(&proxy_environment),
            websocket_proxy_config: Arc::new(proxy_environment.websocket_proxy_config()),
            auto_http_fallback_enabled: true,
            websocket_reuse: config::codex_websocket_reuse(),
            early_reasoning: false,
            auth_manager: Arc::new(CodexAuthManager::new(file_store())),
            request_retry_auth: None,
            base_url: config::codex_base_url(CODEX_API_ENDPOINT),
            header_timeout_ms: timeout_ms,
            body_idle_timeout_ms: HTTP_RESPONSE_BODY_IDLE_TIMEOUT_MS,
            websocket_idle_timeout_ms: super::websocket::WEBSOCKET_IDLE_TIMEOUT_MS,
            #[cfg(test)]
            live_socket_id_handoff: Arc::default(),
        }
    }

    pub fn new_with_client(
        client: reqwest::Client,
        auth_manager: CodexAuthManager<DefaultCodexAuthStore>,
        base_url: String,
    ) -> Self {
        let proxy_environment = ProxyEnvironment::from_env();
        let websocket_proxy_config = proxy_environment.websocket_proxy_config();
        let auto_http_fallback_enabled =
            custom_client_auto_http_fallback_enabled(&base_url, &websocket_proxy_config);
        Self {
            native_client: native_http_client(&proxy_environment),
            websocket_client: websocket_http_client(&proxy_environment),
            websocket_proxy_config: Arc::new(websocket_proxy_config),
            auto_http_fallback_enabled,
            websocket_reuse: config::codex_websocket_reuse(),
            early_reasoning: false,
            client,
            auth_manager: Arc::new(auth_manager),
            request_retry_auth: None,
            base_url,
            header_timeout_ms: config::codex_header_timeout_ms(),
            body_idle_timeout_ms: HTTP_RESPONSE_BODY_IDLE_TIMEOUT_MS,
            websocket_idle_timeout_ms: super::websocket::WEBSOCKET_IDLE_TIMEOUT_MS,
            #[cfg(test)]
            live_socket_id_handoff: Arc::default(),
        }
    }

    #[cfg(test)]
    pub fn new_for_test(
        client: reqwest::Client,
        base_url: String,
        header_timeout_ms: u64,
        body_idle_timeout_ms: u64,
    ) -> Self {
        Self {
            native_client: test_native_http_client(),
            websocket_client: test_websocket_http_client(),
            websocket_proxy_config: Arc::new(super::websocket::WebSocketProxyConfig::direct()),
            auto_http_fallback_enabled: true,
            websocket_reuse: config::codex_websocket_reuse(),
            early_reasoning: false,
            client,
            auth_manager: Arc::new(CodexAuthManager::new(file_store())),
            request_retry_auth: None,
            base_url,
            header_timeout_ms,
            body_idle_timeout_ms,
            websocket_idle_timeout_ms: super::websocket::WEBSOCKET_IDLE_TIMEOUT_MS,
            #[cfg(test)]
            live_socket_id_handoff: Arc::default(),
        }
    }

    /// Messages have their own idle budgets. Share auth and connection pools
    /// without changing the defaults used by search or media requests.
    pub(super) fn for_messages(&self, compact: bool) -> Arc<Self> {
        let idle_timeout_ms = if compact {
            COMPACT_RESPONSE_IDLE_TIMEOUT_MS
        } else {
            MESSAGES_RESPONSE_IDLE_TIMEOUT_MS
        };
        Arc::new(Self {
            body_idle_timeout_ms: idle_timeout_ms,
            websocket_idle_timeout_ms: idle_timeout_ms,
            request_retry_auth: Some(Arc::default()),
            ..self.clone()
        })
    }

    fn remember_retried_auth(&self, auth: &StoredAuth) {
        if let Some(snapshot) = &self.request_retry_auth {
            *snapshot.lock().expect("request auth lock poisoned") = Some(auth.clone());
        }
    }

    async fn auth_for_retry(&self, previous: &StoredAuth) -> Result<StoredAuth, CodexError> {
        self.auth_manager
            .current_auth_for_retry(previous)
            .await
            .map_err(auth_refresh_error)
    }

    async fn get_request_auth(&self) -> Result<StoredAuth, CodexError> {
        let snapshot = self.request_retry_auth.as_deref();
        let bound =
            snapshot.and_then(|auth| auth.lock().expect("request auth lock poisoned").clone());
        if let Some(bound) = bound {
            return self.auth_for_retry(&bound).await;
        }
        let auth = self
            .auth_manager
            .get_auth_shared()
            .await
            .map_err(|error| CodexError {
                status: 401,
                message: "Auth error".to_string(),
                detail: Some(error.to_string()),
                retry_after: None,
                usage_limit: None,
                origin: CodexErrorOrigin::Auth,
            })?;
        if let Some(snapshot) = snapshot {
            let existing = {
                let mut bound = snapshot.lock().expect("request auth lock poisoned");
                match bound.as_ref() {
                    Some(existing) => Some(existing.clone()),
                    None => {
                        *bound = Some(auth.clone());
                        None
                    }
                }
            };
            if let Some(existing) = existing {
                // A concurrent attempt initialized the request while auth was loading.
                return self.auth_for_retry(&existing).await;
            }
        }
        Ok(auth)
    }

    pub(crate) fn websocket_reuse(&self) -> bool {
        self.websocket_reuse
    }

    pub fn auth_manager(&self) -> &CodexAuthManager<DefaultCodexAuthStore> {
        &self.auth_manager
    }

    pub fn body_idle_timeout_ms(&self) -> u64 {
        self.body_idle_timeout_ms
    }

    pub(crate) async fn post_transcription(
        &self,
        base_url: &str,
        input: &super::transcription::PreparedTranscription,
        ctx: &RequestContext,
    ) -> Result<reqwest::Response, CodexError> {
        let url = format!("{}/transcribe", base_url.trim_end_matches('/'));
        let mut auth = self
            .auth_manager
            .get_auth_shared()
            .await
            .map_err(|error| CodexError {
                status: 401,
                message: "Auth error".to_string(),
                detail: Some(error.to_string()),
                retry_after: None,
                usage_limit: None,
                origin: CodexErrorOrigin::Auth,
            })?;
        let mut refresh_attempted = false;

        loop {
            let headers = build_codex_transcription_headers(&auth, ctx)?;
            let response = self.attempt_transcription(&url, &headers, input).await?;
            if response.status() == reqwest::StatusCode::UNAUTHORIZED && !refresh_attempted {
                refresh_attempted = true;
                drop(response);
                auth = self
                    .auth_manager
                    .force_refresh_for_shared(&auth)
                    .await
                    .map_err(auth_refresh_error)?;
                continue;
            }
            return Ok(response);
        }
    }

    async fn attempt_transcription(
        &self,
        url: &str,
        headers: &http::HeaderMap,
        input: &super::transcription::PreparedTranscription,
    ) -> Result<reqwest::Response, CodexError> {
        let part = reqwest::multipart::Part::bytes(input.audio.to_vec())
            .file_name(input.filename.clone())
            .mime_str(&input.content_type)
            .map_err(|error| CodexError {
                status: 400,
                message: "Invalid audio content type".to_string(),
                detail: Some(error.to_string()),
                retry_after: None,
                usage_limit: None,
                origin: CodexErrorOrigin::Http,
            })?;
        let mut form = reqwest::multipart::Form::new().part("file", part);
        if let Some(language) = input.language.as_deref() {
            form = form.text("language", language.to_string());
        }
        let mut request = self.native_client.post(url).multipart(form);
        for (key, value) in headers {
            request = request.header(key.as_str(), value.as_bytes());
        }
        tokio::time::timeout(
            Duration::from_millis(IMAGE_HEADER_TIMEOUT_MS),
            request.send(),
        )
        .await
        .map_err(|_| CodexError {
            status: 0,
            message: format!(
                "Timed out waiting {}ms for Codex transcription response headers",
                IMAGE_HEADER_TIMEOUT_MS
            ),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        })?
        .map_err(|error| CodexError {
            status: 0,
            message: format!("Codex transcription transport error: {error}"),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        })
    }

    pub(crate) async fn post_image_json(
        &self,
        base_url: &str,
        operation: super::images::ImageOperation,
        body: &serde_json::Value,
        ctx: &RequestContext,
    ) -> Result<reqwest::Response, CodexError> {
        let body_json = serde_json::to_vec(body).map_err(|error| CodexError {
            status: 500,
            message: "Failed to serialize image request".to_string(),
            detail: Some(error.to_string()),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        })?;
        let url = format!(
            "{}/{}",
            base_url.trim_end_matches('/'),
            operation.upstream_path()
        );
        let mut auth = self
            .auth_manager
            .get_auth_shared()
            .await
            .map_err(|error| CodexError {
                status: 401,
                message: "Auth error".to_string(),
                detail: Some(error.to_string()),
                retry_after: None,
                usage_limit: None,
                origin: CodexErrorOrigin::Auth,
            })?;
        let mut refresh_attempted = false;

        loop {
            let headers = build_codex_image_headers(&auth, ctx)?;
            let response = self
                .attempt_image_json(&url, &headers, body_json.clone())
                .await?;
            if response.status() == reqwest::StatusCode::UNAUTHORIZED && !refresh_attempted {
                refresh_attempted = true;
                drop(response);
                auth = self
                    .auth_manager
                    .force_refresh_for_shared(&auth)
                    .await
                    .map_err(auth_refresh_error)?;
                continue;
            }
            return Ok(response);
        }
    }

    async fn attempt_image_json(
        &self,
        url: &str,
        headers: &http::HeaderMap,
        body_json: Vec<u8>,
    ) -> Result<reqwest::Response, CodexError> {
        let mut request = self.native_client.post(url);
        for (key, value) in headers {
            request = request.header(key.as_str(), value.as_bytes());
        }
        tokio::time::timeout(
            Duration::from_millis(IMAGE_HEADER_TIMEOUT_MS),
            request.body(body_json).send(),
        )
        .await
        .map_err(|_| CodexError {
            status: 0,
            message: format!(
                "Timed out waiting {}ms for Codex image response headers",
                IMAGE_HEADER_TIMEOUT_MS
            ),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        })?
        .map_err(|error| CodexError {
            status: 0,
            message: format!("Codex image transport error: {error}"),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        })
    }

    pub async fn post_native_responses(
        &self,
        body: &serde_json::Value,
        ctx: &RequestContext,
        use_responses_lite: bool,
        stream: bool,
    ) -> Result<reqwest::Response, CodexError> {
        let body_json = serde_json::to_string(body).map_err(|err| CodexError {
            status: 500,
            message: "Failed to serialize native Responses request".to_string(),
            detail: Some(err.to_string()),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        })?;
        let auth = if let Some(snapshot) = &self.request_retry_auth {
            // Native Responses on a Messages-scoped client is a linked tool
            // review, not a new generation free to select the current login.
            let bound = snapshot.lock().expect("request auth lock poisoned").clone();
            match bound {
                Some(original) => self.auth_manager.get_auth_for_shared(&original).await,
                None => Err(anyhow::anyhow!(
                    "No login bound to the linked Messages request"
                )),
            }
        } else {
            self.auth_manager.get_auth_shared().await
        };
        let mut auth = auth.map_err(|err| CodexError {
            status: 401,
            message: "Auth error".to_string(),
            detail: Some(err.to_string()),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Auth,
        })?;
        let mut refresh_attempted = false;

        loop {
            self.remember_retried_auth(&auth);
            let started_at = Instant::now();
            let headers = build_native_codex_headers(&auth, ctx, use_responses_lite, stream)?;
            if let Some(traffic) = ctx.traffic.as_deref() {
                write_codex_http_request_capture(traffic, &self.base_url, &headers, &body_json);
            }

            let response = self
                .attempt_native_responses(&headers, body_json.clone())
                .await?;
            let status = response.status().as_u16();
            if status == 401 && !refresh_attempted {
                refresh_attempted = true;
                drop(response);
                auth = self
                    .auth_manager
                    .force_refresh_for_shared(&auth)
                    .await
                    .map_err(auth_refresh_error)?;
                continue;
            }

            if let Some(traffic) = ctx.traffic.as_deref() {
                write_live_upstream_response_headers(traffic, &response, started_at.elapsed());
            }
            return Ok(response);
        }
    }

    async fn attempt_native_responses(
        &self,
        headers: &http::HeaderMap,
        body_json: String,
    ) -> Result<reqwest::Response, CodexError> {
        let mut request = self.native_client.post(&self.base_url);
        for (key, value) in headers {
            request = request.header(key.as_str(), value.as_bytes());
        }

        tokio::time::timeout(
            Duration::from_millis(self.header_timeout_ms),
            request.body(body_json).send(),
        )
        .await
        .map_err(|_| CodexError {
            status: 0,
            message: format!(
                "Timed out waiting {}ms for Codex response headers",
                self.header_timeout_ms
            ),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        })?
        .map_err(|err| CodexError {
            status: 0,
            message: format!("Native Responses transport error: {err}"),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        })
    }

    pub async fn post_codex(
        &self,
        body: &ResponsesRequest,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationCandidate>,
    ) -> Result<CodexResponse, CodexError> {
        let reservation =
            continuation.map(super::continuation::ContinuationReservation::from_public_candidate);
        self.post_codex_with_transport_for_consumer(
            body,
            ctx,
            reservation.as_ref(),
            crate::config::codex_transport(),
            false,
        )
        .await
        .map(OwnerAwareCodexResponse::into_response)
    }

    pub(crate) async fn post_codex_for_owner(
        &self,
        body: &ResponsesRequest,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationReservation>,
    ) -> Result<OwnerAwareCodexResponse, CodexError> {
        self.post_codex_with_transport(body, ctx, continuation, crate::config::codex_transport())
            .await
    }

    /// Post a standalone search with session headers derived from `body.id`.
    /// `ctx` supplies local request diagnostics, not the upstream session ID.
    ///
    /// # Errors
    /// Returns an error on authentication, request construction, transport or
    /// upstream failure, or if the response is not a valid search result.
    pub async fn post_search(
        &self,
        body: &SearchRequest,
        ctx: &RequestContext,
    ) -> Result<SearchResponse, CodexError> {
        let mut auth = self
            .auth_manager
            .get_auth_shared()
            .await
            .map_err(|e| CodexError {
                status: 401,
                message: "Auth error".to_string(),
                detail: Some(e.to_string()),
                retry_after: None,
                usage_limit: None,
                origin: CodexErrorOrigin::Auth,
            })?;
        let body_json = serde_json::to_string(body).map_err(|e| CodexError {
            status: 500,
            message: "Failed to serialize search request".to_string(),
            detail: Some(e.to_string()),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        })?;
        let mut auth_refresh_attempted = false;
        let mut retries = 0_u32;

        loop {
            let response = self
                .attempt_post_search(&auth, &body_json, &body.id, ctx)
                .await?;
            if response.status == 401 && !auth_refresh_attempted {
                auth_refresh_attempted = true;
                auth = self
                    .auth_manager
                    .force_refresh_for_shared(&auth)
                    .await
                    .map_err(auth_refresh_error)?;
                continue;
            }
            let failure = if (200..300).contains(&response.status)
                && serde_json::from_slice::<serde_json::Value>(&response.body).is_err()
            {
                // A successful HTTP head supplies no retry authority. A
                // Search SSE failure has to be delimited to supply its own.
                first_complete_http_terminal(&response.body)
                    .and_then(|frame| frame.payload)
                    .and_then(|payload| {
                        successful_http_terminal_failure(&payload, &response.headers)
                    })
            } else {
                codex_response_failure(&response)
            };
            if let Some(failure) = failure {
                let mut error = failure.error;
                if failure.retryable && retries < MAX_BUFFERED_TRANSPORT_RETRIES {
                    let delay = compute_backoff_delay(retries, error.retry_after.as_deref());
                    if !delay.exceeds_budget {
                        retries += 1;
                        sleep(delay.wait_ms).await;
                        auth = self.auth_for_retry(&auth).await?;
                        continue;
                    }
                }
                if response.status == 429 {
                    error.status = 429;
                    error.retry_after = response_retry_after(&response.headers)
                        .map(str::to_owned)
                        .or(error.retry_after);
                }
                return Err(error);
            }
            return serde_json::from_slice(&response.body).map_err(|e| CodexError {
                status: 502,
                message: "Failed to decode Codex search response".to_string(),
                detail: Some(e.to_string()),
                retry_after: None,
                usage_limit: None,
                origin: CodexErrorOrigin::Http,
            });
        }
    }

    pub async fn stream_codex_http_events(
        self: &Arc<Self>,
        body: &ResponsesRequest,
        ctx: &RequestContext,
    ) -> Result<CodexHttpEventReceiver, CodexError> {
        self.stream_codex_http_events_with_refresh_budget(body, ctx, false, false)
            .await
            .map(super::websocket::CodexWebSocketEventStream::into_receiver)
    }

    pub(crate) async fn stream_codex_http_events_for_owner(
        self: &Arc<Self>,
        body: &ResponsesRequest,
        ctx: &RequestContext,
    ) -> Result<super::websocket::CodexWebSocketEventStream, CodexError> {
        self.stream_codex_http_events_with_refresh_budget(body, ctx, false, true)
            .await
    }

    async fn stream_codex_http_events_with_refresh_budget(
        self: &Arc<Self>,
        body: &ResponsesRequest,
        ctx: &RequestContext,
        mut auth_refresh_attempted: bool,
        for_messages: bool,
    ) -> Result<super::websocket::CodexWebSocketEventStream, CodexError> {
        performance::record(|m, elapsed| {
            m.preparation_start.get_or_insert(elapsed);
        });
        let mut auth = self.get_request_auth().await?;
        let body_json = serde_json::to_string(body).map_err(|e| CodexError {
            status: 500,
            message: "Failed to serialize request".to_string(),
            detail: Some(e.to_string()),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        })?;
        performance::record(|m, elapsed| {
            m.preparation_end = Some(elapsed);
            m.serialized_bytes += body_json.len() as u64;
        });
        let use_responses_lite = body.client_metadata.is_some();
        let mut retries = 0_u32;
        let (resp, response_headers, started_at) = loop {
            match self
                .start_http_event_attempt(
                    &mut auth,
                    &body_json,
                    ctx,
                    use_responses_lite,
                    &mut auth_refresh_attempted,
                    None,
                )
                .await
            {
                Ok(attempt) => break attempt,
                Err(failure) if failure.retryable => {
                    let error = failure.error;
                    if retries >= MAX_BUFFERED_TRANSPORT_RETRIES {
                        return Err(error);
                    }
                    let delay = compute_backoff_delay(retries, error.retry_after.as_deref());
                    if delay.exceeds_budget {
                        return Err(error);
                    }
                    retries += 1;
                    sleep(delay.wait_ms).await;
                    auth = self.auth_for_retry(&auth).await?;
                }
                Err(failure) => return Err(failure.error),
            }
        };

        Ok(self.spawn_http_event_stream(
            HttpEventStreamState {
                resp,
                response_headers,
                started_at,
                body_json,
                auth,
                auth_refresh_attempted,
                use_responses_lite,
                retries,
            },
            ctx.clone(),
            for_messages,
        ))
    }

    async fn start_http_event_attempt(
        &self,
        auth: &mut StoredAuth,
        body_json: &str,
        ctx: &RequestContext,
        use_responses_lite: bool,
        auth_refresh_attempted: &mut bool,
        receiver: Option<&super::websocket::EventSender>,
    ) -> Result<(reqwest::Response, Vec<(String, String)>, Instant), CodexRequestFailure> {
        loop {
            if receiver.is_some_and(|tx| tx.is_closed()) {
                return Err(CodexError {
                    status: 0,
                    message: "Codex HTTP receiver closed".to_string(),
                    detail: None,
                    retry_after: None,
                    usage_limit: None,
                    origin: CodexErrorOrigin::Http,
                }
                .into());
            }
            let (resp, started_at) = self
                .start_post_http(auth, body_json, ctx, use_responses_lite)
                .await?;

            if resp.status().as_u16() == 401 && !*auth_refresh_attempted {
                *auth_refresh_attempted = true;
                drop(resp);
                *auth = self
                    .auth_manager
                    .force_refresh_for_shared(auth)
                    .await
                    .map_err(auth_refresh_error)?;
                self.remember_retried_auth(auth);
                *auth = self.auth_for_retry(auth).await?;
                continue;
            }

            if !resp.status().is_success() {
                let response = self
                    .collect_http_response(
                        resp,
                        started_at,
                        ctx,
                        &mut BufferedHttpEvidence::default(),
                    )
                    .await?;
                if let Some(traffic) = ctx.traffic.as_deref() {
                    write_buffered_failure_diagnostics(traffic, &ctx.req_id, &response);
                }
                let mut failure = codex_status_failure(response);
                failure.error.origin = CodexErrorOrigin::Http;
                return Err(failure);
            }

            let status = resp.status().as_u16();
            let headers = response_headers(&resp);
            if let Some(traffic) = ctx.traffic.as_deref() {
                write_upstream_response_headers_capture(
                    traffic,
                    status,
                    started_at.elapsed(),
                    &headers,
                );
            }
            return Ok((resp, headers, started_at));
        }
    }

    pub async fn stream_codex_auto_events(
        self: &Arc<Self>,
        body: &ResponsesRequest,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationCandidate>,
    ) -> Result<super::websocket::CodexWebSocketEventReceiver, CodexError> {
        let reservation =
            continuation.map(super::continuation::ContinuationReservation::from_public_candidate);
        self.stream_codex_auto_events_with_consumer(
            Arc::new(body.clone()),
            ctx,
            reservation.as_ref(),
            LiveWebSocketConsumer::Raw,
        )
        .await
        .map(super::websocket::CodexWebSocketEventStream::into_receiver)
    }

    #[cfg(test)]
    pub(crate) async fn stream_codex_auto_events_for_owner(
        self: &Arc<Self>,
        body: &ResponsesRequest,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationReservation>,
    ) -> Result<super::websocket::CodexWebSocketEventStream, CodexError> {
        self.stream_codex_auto_events_shared_for_owner(Arc::new(body.clone()), ctx, continuation)
            .await
    }

    pub(crate) async fn stream_codex_auto_events_shared_for_owner(
        self: &Arc<Self>,
        body: Arc<ResponsesRequest>,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationReservation>,
    ) -> Result<super::websocket::CodexWebSocketEventStream, CodexError> {
        self.stream_codex_auto_events_with_consumer(
            body,
            ctx,
            continuation,
            LiveWebSocketConsumer::Messages,
        )
        .await
    }

    async fn stream_codex_auto_events_with_consumer(
        self: &Arc<Self>,
        body: Arc<ResponsesRequest>,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationReservation>,
        consumer: LiveWebSocketConsumer,
    ) -> Result<super::websocket::CodexWebSocketEventStream, CodexError> {
        let client = if self.request_retry_auth.is_some() {
            Arc::clone(self)
        } else {
            Arc::new(Self {
                request_retry_auth: Some(Arc::default()),
                ..(**self).clone()
            })
        };
        // Fallback must use the same proxy route and authorization budget.
        let fallback = client
            .auto_http_fallback_enabled
            .then(|| Arc::new(AtomicBool::new(false)));
        let mut websocket = client
            .spawn_live_websocket_events(
                Arc::clone(&body),
                ctx,
                continuation,
                consumer,
                fallback.clone(),
            )
            .await?;
        match websocket.recv().await {
            Some(Err(err))
                if fallback.is_some()
                    && !websocket.had_staged_opening_control()
                    && should_fallback_to_http(&err) =>
            {
                let auth_refresh_attempted = fallback
                    .as_ref()
                    .is_some_and(|used| used.load(Ordering::Acquire));
                let http = client
                    .stream_codex_http_events_with_refresh_budget(
                        &body,
                        ctx,
                        auth_refresh_attempted,
                        matches!(consumer, LiveWebSocketConsumer::Messages),
                    )
                    .await?;
                if websocket.had_intervening_failure() {
                    http.mark_intervening_failure();
                }
                Ok(http)
            }
            Some(item) => {
                let (tx, rx) = tokio::sync::mpsc::channel(64);
                let receiver = websocket.replace_receiver(rx);
                let delivery_aborted = websocket.abort_signal();
                let mut delivery_guard = websocket.delivery_guard();
                tokio::spawn(crate::config::inherit_request_scope(async move {
                    if forward_codex_events(Some(item), receiver, tx).await {
                        if let Some(guard) = delivery_guard.as_mut() {
                            guard.accept();
                        }
                    } else {
                        delivery_aborted.store(true, Ordering::SeqCst);
                    }
                }));
                Ok(websocket)
            }
            None => Err(CodexError {
                status: 0,
                message: "WebSocket connection closed before the first Codex event".to_string(),
                detail: Some(super::websocket::WEBSOCKET_MISSING_TERMINAL_DETAIL.to_string()),
                retry_after: None,
                usage_limit: None,
                origin: CodexErrorOrigin::WebSocket,
            }),
        }
    }

    fn spawn_http_event_stream(
        self: &Arc<Self>,
        state: HttpEventStreamState,
        ctx: RequestContext,
        for_messages: bool,
    ) -> super::websocket::CodexWebSocketEventStream {
        let HttpEventStreamState {
            mut resp,
            mut response_headers,
            mut started_at,
            body_json,
            mut auth,
            mut auth_refresh_attempted,
            use_responses_lite,
            mut retries,
        } = state;
        let client = self.clone();
        let body_idle_timeout_ms = self.body_idle_timeout_ms;
        let req_id = ctx.req_id.clone();
        let traffic = ctx.traffic.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let (rx, publisher) = super::websocket::CodexWebSocketEventStream::pending(rx);
        if retries > 0 || auth_refresh_attempted {
            publisher.mark_intervening_failure();
        }
        let tx = publisher.sender(tx);

        let observation = performance::current();
        let reader = performance::in_scope(observation, async move {
            let _finalization = performance::ReaderFinalization;
            let log = create_logger("codex");
            let mut semantic_output_forwarded = false;

            if tx
                .send_bounded(Ok(serde_json::json!({
                    "type": "keepalive",
                    "_ccp_synthetic": true
                })))
                .await
                .is_err()
            {
                performance::record(|m, elapsed| m.body_cancel = Some(elapsed));
                return;
            }

            'attempts: loop {
                let mut decoder = HttpSseDecoder::default();
                let mut body_bytes = 0_u64;
                let mut body_chunks = 0_u64;
                let mut event_count = 0_u64;
                let mut pending_terminal: Option<serde_json::Value> = None;
                let mut pending_events = super::events::PendingStructuralEvents::default();
                if client.early_reasoning {
                    pending_events = pending_events.with_early_reasoning();
                }

                let mut retry_error = 'read_attempt: loop {
                    let chunk = tokio::select! {
                        _ = tx.closed() => {
                            performance::record(|m, elapsed| m.body_cancel = Some(elapsed));
                            log_http_stream_end(
                                &log,
                                "codex_http_stream_dropped",
                                &req_id,
                                started_at,
                                body_bytes,
                                body_chunks,
                                event_count,
                                None,
                                None,
                            );
                            return;
                        }
                        chunk = tokio::time::timeout(
                            Duration::from_millis(body_idle_timeout_ms),
                            resp.chunk(),
                        ) => chunk
                    };

                    // A complete refusal can survive an interrupted body. A success
                    // still needs clean EOF validation.
                    if pending_terminal.as_ref().is_some_and(|payload| {
                        authoritative_http_terminal(
                            payload,
                            for_messages,
                            semantic_output_forwarded,
                        )
                    }) && match &chunk {
                        Ok(Ok(Some(_))) => false,
                        Ok(Ok(None)) => decoder.finish().is_err(),
                        _ => true,
                    } {
                        let payload = pending_terminal.take().expect("checked terminal failure");
                        log_http_stream_end(
                            &log,
                            "codex_http_stream_failed",
                            &req_id,
                            started_at,
                            body_bytes,
                            body_chunks,
                            event_count,
                            Some("HTTP body ended after an authoritative terminal failure"),
                            super::events::terminal_outcome(&payload),
                        );
                        let _ = tx.send_bounded(Ok(payload)).await;
                        return;
                    }

                    let chunk = match chunk {
                        Ok(Ok(Some(chunk))) => chunk,
                        Ok(Ok(None)) => {
                            let finished = decoder.finish();
                            if finished.is_ok()
                                && let Some(payload) = pending_terminal.take()
                            {
                                let outcome = super::events::terminal_outcome(&payload);
                                let ready = match pending_events
                                    .stage(payload, &mut semantic_output_forwarded)
                                {
                                    Ok(ready) => ready,
                                    Err(()) => {
                                        let _ = tx
                                            .send_bounded(Err(presemantic_limit_error(
                                                CodexErrorOrigin::Http,
                                            )))
                                            .await;
                                        return;
                                    }
                                };
                                for event in ready {
                                    if tx.send_bounded(Ok(event)).await.is_err() {
                                        return;
                                    }
                                }
                                performance::record(|m, elapsed| m.body_complete = Some(elapsed));
                                log_http_stream_end(
                                    &log,
                                    "codex_http_stream_completed",
                                    &req_id,
                                    started_at,
                                    body_bytes,
                                    body_chunks,
                                    event_count,
                                    None,
                                    outcome,
                                );
                                return;
                            }
                            let incomplete_frame = finished.is_err();
                            let error = match finished {
                                Ok(()) => http_sse_error(
                                    "Codex SSE stream ended before a terminal response event",
                                ),
                                Err(error) => error,
                            };
                            log_http_stream_end(
                                &log,
                                "codex_http_stream_failed",
                                &req_id,
                                started_at,
                                body_bytes,
                                body_chunks,
                                event_count,
                                Some(&error.message),
                                None,
                            );
                            if !semantic_output_forwarded
                                && (!for_messages || !incomplete_frame)
                                && retryable_http_stream_error(&error)
                            {
                                break 'read_attempt error;
                            }
                            let _ = tx.send_bounded(Err(error)).await;
                            return;
                        }
                        body_failure => {
                            // Losing a partial frame cannot make replay safer than clean EOF.
                            // Preserve the transport diagnostic, but prevent provider-level retry.
                            let replay_vetoed = for_messages
                                && !semantic_output_forwarded
                                && decoder.finish().is_err();
                            let error = CodexError {
                                status: 0,
                                message: match body_failure {
                                    Ok(Err(err)) => format!(
                                        "Transport error reading Codex response body: {err}"
                                    ),
                                    Err(_) => format!(
                                        "Timed out waiting {body_idle_timeout_ms}ms for the next Codex response body chunk"
                                    ),
                                    Ok(Ok(_)) => unreachable!(),
                                },
                                detail: Some("http_response_body".to_string()),
                                retry_after: None,
                                usage_limit: None,
                                origin: if replay_vetoed {
                                    CodexErrorOrigin::HttpProtocol
                                } else {
                                    CodexErrorOrigin::Http
                                },
                            };
                            log_http_stream_end(
                                &log,
                                "codex_http_stream_failed",
                                &req_id,
                                started_at,
                                body_bytes,
                                body_chunks,
                                event_count,
                                Some(&error.message),
                                None,
                            );
                            if !semantic_output_forwarded && !replay_vetoed {
                                break 'read_attempt error;
                            }
                            let _ = tx.send_bounded(Err(error)).await;
                            return;
                        }
                    };

                    body_bytes = body_bytes.saturating_add(chunk.len() as u64);
                    body_chunks = body_chunks.saturating_add(1);
                    let events = match decoder.push(&chunk) {
                        Ok(events) => events,
                        Err(error) => {
                            decoder.pending_error = Some(error);
                            Vec::new()
                        }
                    };

                    // Publish decoded metadata before any queue or translator
                    // backpressure can delay this ingress chunk.
                    record_http_quota_events(&events);
                    for event in events {
                        let Some(payload) = event.payload else {
                            continue;
                        };
                        performance::record(|m, elapsed| {
                            m.first_upstream_event.get_or_insert(elapsed);
                            if payload.get("type").and_then(serde_json::Value::as_str)
                                == Some("response.output_text.delta")
                                && payload
                                    .get("delta")
                                    .and_then(serde_json::Value::as_str)
                                    .is_some_and(|text| !text.is_empty())
                            {
                                m.first_upstream_text.get_or_insert(elapsed);
                            }
                            if super::events::classify_stream_event(&payload)
                                == super::events::CodexStreamEventKind::Semantic
                            {
                                m.first_semantic.get_or_insert(elapsed);
                            }
                        });
                        event_count = event_count.saturating_add(1);
                        if let Some(traffic) = traffic.as_deref() {
                            write_codex_http_sse_event_capture(
                                traffic,
                                event.event.as_deref(),
                                &payload,
                            );
                        }

                        if pending_terminal.is_some() {
                            if payload["type"] == "ping" {
                                continue;
                            }
                            let message = if super::events::event_is_terminal(&payload) {
                                "Codex SSE stream contained multiple terminal response events"
                            } else {
                                "Codex SSE stream contained a JSON event after its terminal response event"
                            };
                            let failure = pending_terminal.take_if(|payload| {
                                for_messages
                                    && authoritative_http_terminal(
                                        payload,
                                        true,
                                        semantic_output_forwarded,
                                    )
                            });
                            let outcome =
                                failure.as_ref().and_then(super::events::terminal_outcome);
                            let error = http_sse_error(message);
                            log_http_stream_end(
                                &log,
                                "codex_http_stream_failed",
                                &req_id,
                                started_at,
                                body_bytes,
                                body_chunks,
                                event_count,
                                Some(&error.message),
                                outcome,
                            );
                            let _ = tx.send_bounded(failure.ok_or(error)).await;
                            return;
                        }

                        let failure = super::events::classify_event_failure(&payload);
                        if let (Some(failure), Some(traffic)) =
                            (failure.as_ref(), traffic.as_deref())
                        {
                            traffic.write_json(
                                "060-codex-event-error",
                                &failure.diagnostics(
                                    "http_ingress",
                                    "event_failure",
                                    Some(&req_id),
                                    payload.get("type").and_then(serde_json::Value::as_str),
                                    semantic_output_forwarded,
                                ),
                            );
                        }
                        // Messages can stage upstream output without publishing
                        // it to the caller. Keep the HTTP headers with an
                        // authoritative quota failure across that boundary.
                        if (for_messages || !semantic_output_forwarded)
                            && let Some(limit) = super::events::usage_limit_from_event_with_headers(
                                &payload,
                                &response_headers,
                            )
                        {
                            pending_events.clear();
                            let _ = tx
                                .send_bounded(Err(codex_usage_limit_error(
                                    limit,
                                    CodexErrorOrigin::Http,
                                )))
                                .await;
                            return;
                        }
                        if !semantic_output_forwarded
                            && let Some(failure) = failure.as_ref()
                            && failure.retryable()
                        {
                            pending_events.clear();
                            let mut error = codex_event_failure_error(failure.clone());
                            if for_messages {
                                error.retry_after = response_retry_after(&response_headers)
                                    .map(str::to_owned)
                                    .or(error.retry_after);
                            }
                            break 'read_attempt error;
                        }

                        if super::events::terminal_outcome(&payload).is_some() {
                            pending_terminal = Some(payload);
                            continue;
                        }
                        // Messages already has a keepalive for startup. Keep only the
                        // latest usable quota until this attempt commits; a retry must
                        // not carry it to the next attempt's usage. Raw receivers still
                        // receive the original control immediately, as before.
                        if for_messages
                            && !semantic_output_forwarded
                            && payload["type"] == "codex.rate_limits"
                        {
                            if let Some(quota) = into_http_messages_quota(payload)
                                && pending_events.replace_attempt_quota(quota).is_err()
                            {
                                let _ = tx
                                    .send_bounded(Err(presemantic_limit_error(
                                        CodexErrorOrigin::Http,
                                    )))
                                    .await;
                                return;
                            }
                            continue;
                        }
                        let ready =
                            match pending_events.stage(payload, &mut semantic_output_forwarded) {
                                Ok(ready) => ready,
                                Err(()) => {
                                    let _ = tx
                                        .send_bounded(Err(presemantic_limit_error(
                                            CodexErrorOrigin::Http,
                                        )))
                                        .await;
                                    return;
                                }
                            };
                        for event in ready {
                            if tx.send_bounded(Ok(event)).await.is_err() {
                                return;
                            }
                        }
                    }
                    if let Some(error) = decoder.pending_error.take() {
                        let failure = pending_terminal.take_if(|payload| {
                            for_messages
                                && authoritative_http_terminal(
                                    payload,
                                    true,
                                    semantic_output_forwarded,
                                )
                        });
                        let outcome = failure.as_ref().and_then(super::events::terminal_outcome);
                        log_http_stream_end(
                            &log,
                            "codex_http_stream_failed",
                            &req_id,
                            started_at,
                            body_bytes,
                            body_chunks,
                            event_count,
                            Some(&error.message),
                            outcome,
                        );
                        // A decode failure hides the rest of the chunk. Absence of
                        // forwarded output is no longer evidence of precommit.
                        if !for_messages
                            && !semantic_output_forwarded
                            && retryable_http_stream_error(&error)
                        {
                            break 'read_attempt error;
                        }
                        let _ = tx.send_bounded(failure.ok_or(error)).await;
                        return;
                    }
                };

                publisher.mark_intervening_failure();
                loop {
                    if retries >= MAX_BUFFERED_TRANSPORT_RETRIES {
                        let _ = tx.send_bounded(Err(retry_error)).await;
                        return;
                    }
                    let delay = compute_backoff_delay(retries, retry_error.retry_after.as_deref());
                    if delay.exceeds_budget {
                        let _ = tx.send_bounded(Err(retry_error)).await;
                        return;
                    }
                    retries += 1;
                    tokio::select! {
                        biased;
                        _ = tx.closed() => return,
                        _ = sleep(delay.wait_ms) => {}
                    }

                    let next_attempt = tokio::select! {
                        biased;
                        _ = tx.closed() => return,
                        result = async {
                            auth = client.auth_for_retry(&auth).await?;
                            client.start_http_event_attempt(
                                &mut auth,
                                &body_json,
                                &ctx,
                                use_responses_lite,
                                &mut auth_refresh_attempted,
                                Some(&tx),
                            ).await
                        } => result
                    };
                    match next_attempt {
                        Ok((next_resp, next_response_headers, next_started_at)) => {
                            resp = next_resp;
                            response_headers = next_response_headers;
                            started_at = next_started_at;
                            continue 'attempts;
                        }
                        Err(failure) if failure.retryable => {
                            retry_error = failure.error;
                        }
                        Err(failure) => {
                            let _ = tx.send_bounded(Err(failure.error)).await;
                            return;
                        }
                    }
                }
            }
        });
        #[cfg(test)]
        let reader = {
            let finished = HTTP_READER_COMPLETION
                .try_with(std::cell::Cell::take)
                .ok()
                .flatten();
            async move {
                reader.await;
                if let Some(finished) = finished {
                    let _ = finished.send(());
                }
            }
        };
        tokio::spawn(crate::config::inherit_request_scope(reader));

        rx.with_http_owned_event_retries()
    }

    async fn start_websocket_responses_stream(
        &self,
        auth: &mut StoredAuth,
        body: &ResponsesRequest,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationReservation>,
        live_consumer: Option<&super::websocket::EventSender>,
    ) -> Result<super::websocket::CodexWebSocketEventStream, CodexError> {
        let use_responses_lite = body.client_metadata.is_some();
        let headers = build_codex_headers(auth, ctx, use_responses_lite)?;
        let headers = super::websocket::codex_websocket_headers(&headers);
        super::websocket::codex_websocket_responses_stream(
            &self.websocket_client,
            &self.websocket_proxy_config,
            &self.base_url,
            &headers,
            body,
            ctx,
            continuation,
            self.websocket_idle_timeout_ms,
            BoundUpgradeHeaders {
                client: self,
                auth,
                ctx,
                use_responses_lite,
                live_consumer,
            },
        )
        .await
    }

    async fn post_codex_with_transport(
        &self,
        body: &ResponsesRequest,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationReservation>,
        transport: crate::config::CodexTransport,
    ) -> Result<OwnerAwareCodexResponse, CodexError> {
        self.post_codex_with_transport_for_consumer(body, ctx, continuation, transport, true)
            .await
    }

    async fn post_codex_with_transport_for_consumer(
        &self,
        body: &ResponsesRequest,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationReservation>,
        transport: crate::config::CodexTransport,
        for_messages: bool,
    ) -> Result<OwnerAwareCodexResponse, CodexError> {
        use crate::config::CodexTransport;

        let mut auth = self.get_request_auth().await?;

        let mut active_continuation = continuation.cloned();
        let mut auth_refresh_attempted = false;
        let mut transport_failures = 0u32;
        let mut intervening_failure = false;
        loop {
            let mut semantic_committed = false;
            let mut http_evidence = BufferedHttpEvidence {
                for_messages,
                ..BufferedHttpEvidence::default()
            };
            let result = match transport {
                CodexTransport::Http => {
                    let body_json = serde_json::to_string(body).map_err(|e| CodexError {
                        status: 500,
                        message: "Failed to serialize request".to_string(),
                        detail: Some(e.to_string()),
                        retry_after: None,
                        usage_limit: None,
                        origin: CodexErrorOrigin::Http,
                    })?;
                    self.attempt_post_http(
                        &auth,
                        &body_json,
                        ctx,
                        body.client_metadata.is_some(),
                        &mut http_evidence,
                    )
                    .await
                    .map(|response| OwnerAwareCodexResponse::new(response, None))
                }
                CodexTransport::WebSocket => {
                    match self
                        .start_websocket_responses_stream(
                            &mut auth,
                            body,
                            ctx,
                            active_continuation.as_ref(),
                            None,
                        )
                        .await
                    {
                        Ok(events) => {
                            super::websocket::collect_codex_websocket_response(
                                events,
                                ctx.traffic.as_deref(),
                                std::time::Instant::now(),
                                &mut semantic_committed,
                            )
                            .await
                        }
                        Err(error) => Err(error),
                    }
                }
                CodexTransport::Auto => {
                    let ws_result = match self
                        .start_websocket_responses_stream(
                            &mut auth,
                            body,
                            ctx,
                            active_continuation.as_ref(),
                            None,
                        )
                        .await
                    {
                        Ok(events) => {
                            super::websocket::collect_codex_websocket_response(
                                events,
                                ctx.traffic.as_deref(),
                                std::time::Instant::now(),
                                &mut semantic_committed,
                            )
                            .await
                        }
                        Err(error) => Err(error),
                    };
                    match ws_result {
                        Ok(response) => Ok(response),
                        Err(err)
                            if !semantic_committed
                                && should_recover_append(&err, active_continuation.as_ref()) =>
                        {
                            // Drop stale continuation state before considering a
                            // replacement transport or connection.
                            Err(err)
                        }
                        Err(err)
                            if !semantic_committed
                                && self.auto_http_fallback_enabled
                                && should_fallback_to_http(&err) =>
                        {
                            // A failed upgrade is a retry boundary even without a 401.
                            auth = self.auth_for_retry(&auth).await?;
                            let body_json =
                                serde_json::to_string(body).map_err(|e| CodexError {
                                    status: 500,
                                    message: "Failed to serialize request".to_string(),
                                    detail: Some(e.to_string()),
                                    retry_after: None,
                                    usage_limit: None,
                                    origin: CodexErrorOrigin::Http,
                                })?;
                            self.attempt_post_http(
                                &auth,
                                &body_json,
                                ctx,
                                body.client_metadata.is_some(),
                                &mut http_evidence,
                            )
                            .await
                            .map(|response| OwnerAwareCodexResponse::new(response, None))
                        }
                        Err(err) => Err(err),
                    }
                }
            };

            let replay_allowed =
                !semantic_committed && http_evidence.replay == HttpReplayEvidence::Precommit;
            if replay_allowed
                && should_refresh_after_unauthorized(&result, auth_refresh_attempted, transport)
            {
                auth_refresh_attempted = true;
                match self.auth_manager.force_refresh_for_shared(&auth).await {
                    Ok(new_auth) => {
                        self.remember_retried_auth(&new_auth);
                        auth = self.auth_for_retry(&new_auth).await?;
                        invalidate_live_continuation_pool(active_continuation.as_ref());
                        active_continuation =
                            full_context_continuation(active_continuation.as_ref());
                        continue;
                    }
                    Err(e) => {
                        return Err(CodexError {
                            status: 401,
                            message: "Unauthorized".to_string(),
                            detail: Some(e.to_string()),
                            retry_after: None,
                            usage_limit: None,
                            origin: CodexErrorOrigin::Http,
                        });
                    }
                }
            }

            if let (Ok(response), Some(traffic)) = (&result, ctx.traffic.as_deref()) {
                write_buffered_failure_diagnostics(traffic, &ctx.req_id, response);
            }

            let failure = match http_evidence.terminal {
                Some(BufferedHttpTerminal::Failure(failure)) => Some(failure),
                // Leave the entire success body to the Messages validator.
                Some(BufferedHttpTerminal::Success) => None,
                None => result
                    .as_ref()
                    .ok()
                    .and_then(|response| codex_response_failure(response)),
            };
            if let Some(failure) = failure {
                let retryable = replay_allowed && failure.retryable;
                let error = failure.error;
                if retryable && transport_failures < MAX_BUFFERED_TRANSPORT_RETRIES {
                    let delay =
                        compute_backoff_delay(transport_failures, error.retry_after.as_deref());
                    if delay.exceeds_budget {
                        return Err(error);
                    }
                    log_buffered_retry(
                        ctx,
                        transport,
                        transport_failures + 1,
                        delay.wait_ms,
                        error.status,
                        "upstream_event",
                        &error.message,
                    );
                    intervening_failure = true;
                    transport_failures += 1;
                    active_continuation = full_context_continuation(active_continuation.as_ref());
                    sleep(delay.wait_ms).await;
                    auth = self.auth_for_retry(&auth).await?;
                    continue;
                }
                if retryable {
                    log_buffered_retry_exhausted(
                        ctx,
                        transport,
                        error.status,
                        "upstream_event",
                        &error.message,
                    );
                }
                return Err(error);
            }

            match result {
                Ok(mut response) => {
                    response.empty_completion_replay_allowed =
                        http_evidence.replay != HttpReplayEvidence::ObservationLost;
                    return Ok(response
                        .with_intervening_failure(intervening_failure || auth_refresh_attempted));
                }
                Err(err)
                    if replay_allowed
                        && should_recover_append(&err, active_continuation.as_ref()) =>
                {
                    intervening_failure = true;
                    active_continuation = full_context_continuation(active_continuation.as_ref());
                    auth = self.auth_for_retry(&auth).await?;
                    continue;
                }
                Err(err) => {
                    let retryable = replay_allowed && is_retryable_transport_error(&err);
                    if retryable && transport_failures < MAX_BUFFERED_TRANSPORT_RETRIES {
                        let delay =
                            compute_backoff_delay(transport_failures, err.retry_after.as_deref());
                        if delay.exceeds_budget {
                            return Err(err);
                        }
                        log_buffered_retry(
                            ctx,
                            transport,
                            transport_failures + 1,
                            delay.wait_ms,
                            err.status,
                            codex_error_origin_name(err.origin),
                            &err.message,
                        );
                        intervening_failure = true;
                        transport_failures += 1;
                        sleep(delay.wait_ms).await;
                        auth = self.auth_for_retry(&auth).await?;
                        continue;
                    }
                    if retryable {
                        log_buffered_retry_exhausted(
                            ctx,
                            transport,
                            err.status,
                            codex_error_origin_name(err.origin),
                            &err.message,
                        );
                    }
                    return Err(err);
                }
            }
        }
    }

    pub async fn stream_codex_websocket_events(
        self: &Arc<Self>,
        body: &ResponsesRequest,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationCandidate>,
    ) -> Result<super::websocket::CodexWebSocketEventReceiver, CodexError> {
        let reservation =
            continuation.map(super::continuation::ContinuationReservation::from_public_candidate);
        self.spawn_live_websocket_events(
            Arc::new(body.clone()),
            ctx,
            reservation.as_ref(),
            LiveWebSocketConsumer::Raw,
            None,
        )
        .await
        .map(super::websocket::CodexWebSocketEventStream::into_receiver)
    }

    #[cfg(test)]
    pub(crate) async fn stream_codex_websocket_events_for_owner(
        self: &Arc<Self>,
        body: &ResponsesRequest,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationReservation>,
    ) -> Result<super::websocket::CodexWebSocketEventStream, CodexError> {
        self.stream_codex_websocket_events_shared_for_owner(
            Arc::new(body.clone()),
            ctx,
            continuation,
        )
        .await
    }

    pub(crate) async fn stream_codex_websocket_events_shared_for_owner(
        self: &Arc<Self>,
        body: Arc<ResponsesRequest>,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationReservation>,
    ) -> Result<super::websocket::CodexWebSocketEventStream, CodexError> {
        self.spawn_live_websocket_events(
            body,
            ctx,
            continuation,
            LiveWebSocketConsumer::Messages,
            None,
        )
        .await
    }

    async fn spawn_live_websocket_events(
        self: &Arc<Self>,
        body: Arc<ResponsesRequest>,
        ctx: &RequestContext,
        continuation: Option<&super::continuation::ContinuationReservation>,
        consumer: LiveWebSocketConsumer,
        auto_http_fallback: Option<Arc<AtomicBool>>,
    ) -> Result<super::websocket::CodexWebSocketEventStream, CodexError> {
        let auth = self.get_request_auth().await?;

        let client = self.clone();
        let ctx = ctx.clone();
        let continuation = continuation.cloned();
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let (rx, socket_id_publisher) = super::websocket::CodexWebSocketEventStream::pending(rx);
        let rx = rx.track_attempt(continuation.as_ref(), true);
        let rx = if matches!(consumer, LiveWebSocketConsumer::Messages) {
            rx.with_generation_monitoring()
        } else {
            rx
        };
        let tx = socket_id_publisher.sender(tx);
        tokio::spawn(crate::config::inherit_request_scope(async move {
            client
                .coordinate_live_websocket_events(
                    body,
                    ctx,
                    continuation,
                    auth,
                    tx,
                    socket_id_publisher,
                    consumer,
                    auto_http_fallback,
                )
                .await;
        }));

        Ok(rx)
    }

    #[allow(clippy::too_many_arguments)]
    async fn coordinate_live_websocket_events(
        &self,
        body: Arc<ResponsesRequest>,
        ctx: RequestContext,
        mut continuation: Option<super::continuation::ContinuationReservation>,
        mut auth: StoredAuth,
        tx: super::websocket::EventSender,
        socket_id_publisher: super::websocket::CodexWebSocketSocketIdPublisher,
        consumer: LiveWebSocketConsumer,
        auto_http_fallback: Option<Arc<AtomicBool>>,
    ) {
        let mut auth_refresh_attempted = false;
        let mut forwarded_any = false;
        let mut retrying = false;
        let mut auto_probe_has_ws_event = false;
        let mut generation_started = false;
        #[cfg(test)]
        let mut _handoff_finished = None;

        'attempt: loop {
            if tx.is_closed() {
                abort_abandoned_live_continuation(continuation.as_ref(), &socket_id_publisher);
                return;
            }
            socket_id_publisher.publish(None);
            socket_id_publisher.publish_diagnostic_attempt(None);
            let checked = if retrying {
                tokio::select! {
                    biased;
                    _ = tx.closed() => {
                        abort_abandoned_live_continuation(continuation.as_ref(), &socket_id_publisher);
                        return;
                    }
                    result = self.auth_for_retry(&auth) => result.map(|current| auth = current),
                }
            } else {
                retrying = true;
                Ok(())
            };
            if let Err(err) = checked {
                if tx.send_bounded(Err(err)).await.is_err() {
                    abort_abandoned_live_continuation(continuation.as_ref(), &socket_id_publisher);
                }
                return;
            }
            let start = self.start_websocket_responses_stream(
                &mut auth,
                &body,
                &ctx,
                continuation.as_ref(),
                Some(&tx),
            );
            let refresh_available = !(auth_refresh_attempted || forwarded_any);
            let mut stream = tokio::select! {
                biased;
                _ = tx.closed() => {
                    abort_abandoned_live_continuation(
                        continuation.as_ref(),
                        &socket_id_publisher,
                    );
                    return;
                }
                result = start => match result {
                    Ok(stream) => stream,
                    // As in buffered Auto, a pre-write origin 401 can be WS-only.
                    // Let the eligible HTTP fallback own the authorization decision.
                    Err(err) if refresh_available && is_refreshable_unauthorized(&err)
                        && !(auto_http_fallback.is_some() && !auto_probe_has_ws_event && should_fallback_to_http(&err)) => {
                        auth_refresh_attempted = true;
                        if let Some(used) = &auto_http_fallback {
                            used.store(true, Ordering::Release);
                        }
                        socket_id_publisher.mark_intervening_failure();
                        invalidate_live_continuation_pool(continuation.as_ref());
                        let refresh = self.auth_manager.force_refresh_for_shared(&auth);
                        auth = match tokio::select! { biased; _ = tx.closed() => { abort_abandoned_live_continuation(continuation.as_ref(), &socket_id_publisher); return; }, result = refresh => result } {
                            Ok(auth) => {
                                if tx.is_closed() {
                                    abort_abandoned_live_continuation(
                                        continuation.as_ref(),
                                        &socket_id_publisher,
                                    );
                                    return;
                                }
                                auth
                            },
                            Err(refresh_err) => {
                                if tx.send_bounded(Err(auth_refresh_error(refresh_err))).await.is_err() {
                                    abort_abandoned_live_continuation(
                                        continuation.as_ref(),
                                        &socket_id_publisher,
                                    );
                                }
                                return;
                            }
                        };
                        self.remember_retried_auth(&auth);
                        continuation = full_context_continuation(continuation.as_ref());
                        continue 'attempt;
                    }
                    Err(err) if should_recover_append(&err, continuation.as_ref()) => {
                        socket_id_publisher.mark_intervening_failure();
                        continuation = full_context_continuation(continuation.as_ref());
                        continue 'attempt;
                    }
                    Err(err) => {
                        if tx.send_bounded(Err(err)).await.is_err() {
                            abort_abandoned_live_continuation(
                                continuation.as_ref(),
                                &socket_id_publisher,
                            );
                        }
                        return;
                    }
                }
            };

            let mut pending_events = super::events::PendingStructuralEvents::default();
            if matches!(consumer, LiveWebSocketConsumer::Messages) {
                pending_events = pending_events.defer_attempt_metadata();
            }
            if self.early_reasoning {
                pending_events = pending_events.with_early_reasoning();
            }
            loop {
                let item = tokio::select! {
                    biased;
                    _ = tx.closed() => {
                        if let Some(reservation) = continuation.as_ref() {
                            super::websocket::invalidate_codex_websocket_pool_socket(
                                reservation,
                                stream.socket_id(),
                            );
                        }
                        abort_abandoned_live_continuation(
                            continuation.as_ref(),
                            &socket_id_publisher,
                        );
                        return;
                    }
                    item = stream.recv() => item,
                };
                if tx.is_closed() {
                    if let Some(reservation) = continuation.as_ref() {
                        super::websocket::invalidate_codex_websocket_pool_socket(
                            reservation,
                            stream.socket_id(),
                        );
                    }
                    abort_abandoned_live_continuation(continuation.as_ref(), &socket_id_publisher);
                    return;
                }
                let Some(item) = item else {
                    if stream.delivery_aborted() {
                        socket_id_publisher.abort_delivery();
                    }
                    return;
                };
                if stream.had_intervening_failure() {
                    socket_id_publisher.mark_intervening_failure();
                }
                let socket_id = stream.socket_id();
                #[cfg(test)]
                if let Some(id) = socket_id {
                    let handoff = self.live_socket_id_handoff.lock().unwrap().take();
                    if let Some(handoff) = handoff {
                        _handoff_finished = Some(handoff.finished);
                        handoff.ready.send(id).unwrap();
                        // Drop the Auto receiver in this task, before publishing the ID
                        // and before the relay can close its own receiver.
                        drop(handoff.resume.await.expect("socket ID handoff resumed"));
                    }
                }
                if !socket_id_publisher.publish_forwarded_socket(socket_id) {
                    // The outer guard may have dropped before seeing this ID.
                    // Keep the inner guard armed to retire the exact publication.
                    return;
                }
                socket_id_publisher.publish_diagnostic_attempt(stream.diagnostic_attempt_id());

                let unauthorized = match &item {
                    Err(err) => err.status == 401,
                    Ok(payload) => super::websocket::event_error_status(payload) == Some(401),
                };
                if unauthorized && !auth_refresh_attempted && !forwarded_any {
                    auth_refresh_attempted = true;
                    if let Some(used) = &auto_http_fallback {
                        used.store(true, Ordering::Release);
                    }
                    socket_id_publisher.mark_intervening_failure();
                    invalidate_live_continuation_pool(continuation.as_ref());
                    let refresh = self.auth_manager.force_refresh_for_shared(&auth);
                    auth = match tokio::select! { biased; _ = tx.closed() => { abort_abandoned_live_continuation(continuation.as_ref(), &socket_id_publisher); return; }, result = refresh => result }
                    {
                        Ok(auth) => {
                            if tx.is_closed() {
                                if let Some(reservation) = continuation.as_ref() {
                                    super::websocket::invalidate_codex_websocket_pool_socket(
                                        reservation,
                                        stream.socket_id(),
                                    );
                                }
                                abort_abandoned_live_continuation(
                                    continuation.as_ref(),
                                    &socket_id_publisher,
                                );
                                return;
                            }
                            auth
                        }
                        Err(refresh_err) => {
                            if tx
                                .send_bounded(Err(auth_refresh_error(refresh_err)))
                                .await
                                .is_err()
                            {
                                if let Some(reservation) = continuation.as_ref() {
                                    super::websocket::invalidate_codex_websocket_pool_socket(
                                        reservation,
                                        stream.socket_id(),
                                    );
                                }
                                abort_abandoned_live_continuation(
                                    continuation.as_ref(),
                                    &socket_id_publisher,
                                );
                            }
                            return;
                        }
                    };
                    self.remember_retried_auth(&auth);
                    continuation = full_context_continuation(continuation.as_ref());
                    continue 'attempt;
                }

                if let Err(err) = &item
                    && should_recover_append(err, continuation.as_ref())
                    && !forwarded_any
                {
                    socket_id_publisher.mark_intervening_failure();
                    continuation = full_context_continuation(continuation.as_ref());
                    continue 'attempt;
                }

                let terminal = item.as_ref().is_err()
                    || item.as_ref().is_ok_and(super::websocket::is_terminal_event);
                match item {
                    Ok(payload) => {
                        // Observe opening activity before staging attempt-specific metadata.
                        if matches!(consumer, LiveWebSocketConsumer::Messages)
                            && !generation_started
                            && super::codex_generation_event(&payload)
                        {
                            if let Some(monitor) = ctx.monitor.as_ref() {
                                monitor.generation_started(&ctx.req_id);
                            }
                            generation_started = true;
                        }

                        let ready = match pending_events.stage(payload, &mut forwarded_any) {
                            Ok(ready) => ready,
                            Err(()) => {
                                let _ = tx
                                    .send_bounded(Err(presemantic_limit_error(
                                        CodexErrorOrigin::WebSocket,
                                    )))
                                    .await;
                                abort_abandoned_live_continuation(
                                    continuation.as_ref(),
                                    &socket_id_publisher,
                                );
                                return;
                            }
                        };
                        if pending_events.just_staged_opening_control() {
                            // Before identity/quota staging, this control reached Auto's
                            // first-event probe. Withhold the metadata, not that cutoff.
                            auto_probe_has_ws_event = true;
                            socket_id_publisher.mark_staged_opening_control();
                        }
                        for event in ready {
                            auto_probe_has_ws_event = true;
                            if tx.send_bounded(Ok(event)).await.is_err() {
                                return;
                            }
                        }
                    }
                    Err(err) => {
                        if tx.send_bounded(Err(err)).await.is_err() {
                            if let Some(reservation) = continuation.as_ref() {
                                super::websocket::invalidate_codex_websocket_pool_socket(
                                    reservation,
                                    stream.socket_id(),
                                );
                            }
                            abort_abandoned_live_continuation(
                                continuation.as_ref(),
                                &socket_id_publisher,
                            );
                            return;
                        }
                    }
                }
                if terminal {
                    stream.accept_terminal();
                    return;
                }
            }
        }
    }

    async fn attempt_post_http(
        &self,
        auth: &StoredAuth,
        body_json: &str,
        ctx: &RequestContext,
        use_responses_lite: bool,
        evidence: &mut BufferedHttpEvidence,
    ) -> Result<CodexResponse, CodexError> {
        let (resp, started_at) = self
            .start_post_http(auth, body_json, ctx, use_responses_lite)
            .await?;
        self.collect_http_response(resp, started_at, ctx, evidence)
            .await
    }

    async fn start_post_http(
        &self,
        auth: &StoredAuth,
        body_json: &str,
        ctx: &RequestContext,
        use_responses_lite: bool,
    ) -> Result<(reqwest::Response, Instant), CodexError> {
        let url = &self.base_url;
        let headers = build_codex_headers(auth, ctx, use_responses_lite)?;

        if let Some(traffic) = ctx.traffic.as_deref() {
            write_codex_http_request_capture(traffic, url, &headers, body_json);
        }

        let mut req_builder = self.client.post(url);
        for (key, value) in headers.iter() {
            req_builder = req_builder.header(key.as_str(), value.as_bytes());
        }

        let started_at = Instant::now();
        performance::record(|m, _| {
            m.attempts += 1;
            m.full_request_clone_bytes += body_json.len() as u64;
        });
        let send_fut = req_builder.body(body_json.to_string()).send();
        let header_timeout_dur = Duration::from_millis(self.header_timeout_ms);

        let resp = tokio::time::timeout(header_timeout_dur, send_fut)
            .await
            .map_err(|_| CodexError {
                status: 0,
                message: format!(
                    "Timed out waiting {}ms for Codex response headers",
                    self.header_timeout_ms
                ),
                detail: Some(HTTP_RESPONSE_HEADERS_DETAIL.to_string()),
                retry_after: None,
                usage_limit: None,
                origin: CodexErrorOrigin::Http,
            })?
            .map_err(|e| {
                if is_http_proxy_auth_required(&e) {
                    CodexError {
                        status: 0,
                        message: "Proxy authorization required for Codex HTTP CONNECT".to_string(),
                        detail: Some(HTTP_PROXY_AUTH_REQUIRED_DETAIL.to_string()),
                        retry_after: None,
                        usage_limit: None,
                        origin: CodexErrorOrigin::Http,
                    }
                } else if is_retryable_reqwest_error(&e) {
                    CodexError {
                        status: 0,
                        message: format!("Transport error: {e}"),
                        detail: None,
                        retry_after: None,
                        usage_limit: None,
                        origin: CodexErrorOrigin::Http,
                    }
                } else {
                    CodexError {
                        status: 0,
                        message: format!("Network error: {e}"),
                        detail: None,
                        retry_after: None,
                        usage_limit: None,
                        origin: CodexErrorOrigin::Http,
                    }
                }
            })?;

        performance::record(|m, elapsed| {
            m.response_headers.get_or_insert(elapsed);
        });
        Ok((resp, started_at))
    }

    async fn collect_http_response(
        &self,
        mut resp: reqwest::Response,
        started_at: Instant,
        ctx: &RequestContext,
        evidence: &mut BufferedHttpEvidence,
    ) -> Result<CodexResponse, CodexError> {
        let success = resp.status().is_success();
        let status = resp.status().as_u16();
        let headers = response_headers(&resp);

        let mut body_bytes = Vec::new();
        let mut observer = success.then(HttpQuotaObserver::for_buffered_messages);
        let mut output_guard = BufferedOutputGuard::default();
        let mut response_started = false;
        let mut body_incomplete = false;
        let body_error = loop {
            let result = tokio::time::timeout(
                Duration::from_millis(self.body_idle_timeout_ms),
                resp.chunk(),
            )
            .await;
            let chunk = match result {
                Ok(Ok(chunk)) => chunk,
                _ if !success
                    || matches!(evidence.terminal, Some(BufferedHttpTerminal::Failure(_)))
                    || serde_json::from_slice(&body_bytes).is_ok_and(|payload| {
                        authoritative_http_terminal(&payload, true, false)
                    }) =>
                {
                    // Keep the HTTP response head (and any complete failure),
                    // not a transport retry divorced from status and Retry-After.
                    body_incomplete = true;
                    if success && evidence.terminal.is_some() {
                        evidence.replay = HttpReplayEvidence::ObservationLost;
                    }
                    break None;
                }
                error => {
                    break Some(CodexError {
                        status: 0,
                        message: match error {
                            Ok(Err(error)) => {
                                format!("Transport error reading Codex response body: {error}")
                            }
                            Err(_) => format!(
                                "Timed out waiting {}ms for the next Codex response body chunk",
                                self.body_idle_timeout_ms
                            ),
                            Ok(Ok(_)) => unreachable!(),
                        },
                        detail: Some("http_response_body".to_string()),
                        retry_after: None,
                        usage_limit: None,
                        origin: CodexErrorOrigin::Http,
                    });
                }
            };

            let Some(chunk) = chunk else {
                break None;
            };
            if !response_started {
                if let Some(monitor) = ctx.monitor.as_ref() {
                    monitor.generation_started(&ctx.req_id);
                }
                response_started = true;
            }
            if !success && chunk.len() > MAX_HTTP_ERROR_BODY_BYTES.saturating_sub(body_bytes.len())
            {
                body_bytes
                    .extend_from_slice(&chunk[..MAX_HTTP_ERROR_BODY_BYTES - body_bytes.len()]);
                body_incomplete = true;
                break None;
            }
            if let Some(observer) = observer.as_mut() {
                observer.observe_with(&chunk, |payload| {
                    if evidence.terminal.is_some() {
                        return;
                    }
                    if super::events::event_is_terminal(payload) {
                        let terminal = successful_http_terminal_failure(payload, &headers)
                            .map_or(BufferedHttpTerminal::Success, BufferedHttpTerminal::Failure);
                        evidence.terminal = Some(terminal);
                    } else if evidence.replay == HttpReplayEvidence::Precommit
                        && output_guard.commits_output(payload)
                    {
                        evidence.replay = HttpReplayEvidence::Committed;
                    }
                });
                // Broken observation is not semantic output, but it does not
                // prove that replay is safe either.
                if observer.0.is_none() {
                    evidence.replay = HttpReplayEvidence::ObservationLost;
                }
            }
            body_bytes.extend_from_slice(&chunk);
        };

        if body_error.is_none()
            && let Some(traffic) = ctx.traffic.as_deref()
        {
            if !success || body_incomplete {
                write_upstream_response_headers_capture(
                    traffic,
                    status,
                    started_at.elapsed(),
                    &headers,
                );
                traffic.write_json(
                    "031-upstream-error-body",
                    &serde_json::json!({
                        "retainedBytes": body_bytes.len(),
                        "incomplete": body_incomplete,
                    }),
                );
            } else {
                write_upstream_response_capture(
                    traffic,
                    status,
                    started_at.elapsed(),
                    &headers,
                    &body_bytes,
                );
            }
        }

        if !success {
            retain_http_rejection_evidence(&mut body_bytes, status, body_incomplete);
        }
        let unfinished_data = observer
            .as_ref()
            .and_then(|observer| observer.0.as_ref())
            .is_some_and(HttpSseDecoder::has_unfinished_data);
        let body_error = body_error.map(|mut error| {
            if evidence.for_messages
                && unfinished_data
                && evidence.replay == HttpReplayEvidence::Precommit
            {
                evidence.replay = HttpReplayEvidence::ObservationLost;
                error.origin = CodexErrorOrigin::HttpProtocol;
            }
            error
        });
        let validation_error = body_error.or_else(|| {
            let observer = observer.as_ref()?;
            let message = if unfinished_data {
                evidence.replay = HttpReplayEvidence::ObservationLost;
                "Codex SSE stream ended with an incomplete frame"
            } else if evidence.terminal.is_none() && observer.0.is_none() {
                "Codex SSE observation stopped before a complete terminal frame"
            } else {
                return None;
            };
            // The loose buffered parser cannot certify a terminal beyond the
            // observed prefix or without a real blank-line delimiter.
            let mut error = http_sse_error(message);
            error.origin = CodexErrorOrigin::HttpProtocol;
            Some(error)
        });
        let response = CodexResponse {
            body: body_bytes,
            status,
            headers,
            transport: ActualTransport::Http,
        };
        if let Some(error) = validation_error {
            if let Some(traffic) = ctx.traffic.as_deref() {
                // Diagnostic decoding is not replay evidence, even when it
                // recognizes an error past the end of bounded observation.
                write_buffered_failure_diagnostics(traffic, &ctx.req_id, &response);
            }
            return Err(error);
        }
        Ok(response)
    }

    async fn attempt_post_search(
        &self,
        auth: &StoredAuth,
        body_json: &str,
        search_id: &str,
        ctx: &RequestContext,
    ) -> Result<CodexResponse, CodexError> {
        let url = search_endpoint(&self.base_url);
        let mut headers = build_codex_search_headers_for_session(auth, Some(search_id))?;
        headers.insert("session_id", header_value("session_id", search_id)?);

        if let Some(traffic) = ctx.traffic.as_deref() {
            write_codex_http_request_capture(traffic, &url, &headers, body_json);
        }

        let mut request = self.client.post(&url);
        for (key, value) in headers.iter() {
            request = request.header(key.as_str(), value.as_bytes());
        }
        let started_at = Instant::now();
        let mut response = tokio::time::timeout(
            Duration::from_millis(self.header_timeout_ms),
            request.body(body_json.to_string()).send(),
        )
        .await
        .map_err(|_| CodexError {
            status: 0,
            message: format!(
                "Timed out waiting {}ms for Codex search response headers",
                self.header_timeout_ms
            ),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        })?
        .map_err(|e| CodexError {
            status: 0,
            message: format!("Codex search network error: {e}"),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        })?;

        let status = response.status().as_u16();
        let headers = response_headers(&response);
        if !response.status().is_success() {
            let (mut body, incomplete) = collect_standalone_http_rejection_with_decoder(
                &mut response,
                self.body_idle_timeout_ms,
                Some(ctx),
                HttpSseDecoder::ignoring_whitespace_data(),
            )
            .await;
            if let Some(traffic) = ctx.traffic.as_deref() {
                write_upstream_response_headers_capture(
                    traffic,
                    status,
                    started_at.elapsed(),
                    &headers,
                );
                traffic.write_json(
                    "031-upstream-error-body",
                    &serde_json::json!({"retainedBytes": body.len(), "incomplete": incomplete}),
                );
            }
            if !incomplete && serde_json::from_slice::<serde_json::Value>(&body).is_err() {
                // The buffered SSE parser also accepts an undelimited tail.
                // Only complete frames are evidence for Search's retry delay.
                let terminal = first_complete_http_terminal(&body).and_then(|frame| frame.payload);
                body = terminal.map_or_else(Vec::new, |payload| {
                    encode_sse_event(None, &payload.to_string())
                });
            }
            return Ok(CodexResponse {
                body,
                status,
                headers,
                transport: ActualTransport::Http,
            });
        }
        let mut body = Vec::new();
        let mut response_started = false;
        loop {
            let chunk = tokio::time::timeout(
                Duration::from_millis(self.body_idle_timeout_ms),
                response.chunk(),
            )
            .await
            .map_err(|_| CodexError {
                status: 0,
                message: format!(
                    "Timed out waiting {}ms for the next Codex search response body chunk",
                    self.body_idle_timeout_ms
                ),
                detail: Some("http_response_body".to_string()),
                retry_after: None,
                usage_limit: None,
                origin: CodexErrorOrigin::Http,
            })?
            .map_err(|e| CodexError {
                status: 0,
                message: format!("Transport error reading Codex search response body: {e}"),
                detail: Some("http_response_body".to_string()),
                retry_after: None,
                usage_limit: None,
                origin: CodexErrorOrigin::Http,
            })?;
            let Some(chunk) = chunk else {
                break;
            };
            if !response_started {
                if let Some(monitor) = ctx.monitor.as_ref() {
                    monitor.generation_started(&ctx.req_id);
                }
                response_started = true;
            }
            body.extend_from_slice(&chunk);
        }

        if let Some(traffic) = ctx.traffic.as_deref() {
            write_upstream_response_capture(traffic, status, started_at.elapsed(), &headers, &body);
        }

        Ok(CodexResponse {
            body,
            status,
            headers,
            transport: ActualTransport::Http,
        })
    }
}

// Chat and Search keep the rejection head separately from this bounded body.
// A body read failure must not turn a received rejection into a transport error.
pub(super) async fn collect_standalone_http_rejection(
    response: &mut reqwest::Response,
    idle_timeout_ms: u64,
    ctx: Option<&RequestContext>,
) -> (Vec<u8>, bool) {
    collect_standalone_http_rejection_with_decoder(
        response,
        idle_timeout_ms,
        ctx,
        HttpSseDecoder::for_buffered_body(),
    )
    .await
}

async fn collect_standalone_http_rejection_with_decoder(
    response: &mut reqwest::Response,
    idle_timeout_ms: u64,
    mut ctx: Option<&RequestContext>,
    mut decoder: HttpSseDecoder,
) -> (Vec<u8>, bool) {
    let mut body = Vec::new();
    let capped = loop {
        let chunk =
            match tokio::time::timeout(Duration::from_millis(idle_timeout_ms), response.chunk())
                .await
            {
                Ok(Ok(Some(chunk))) => chunk,
                Ok(Ok(None)) => return (body, false),
                Ok(Err(_)) | Err(_) => break false,
            };
        if let Some(ctx) = ctx.take()
            && let Some(monitor) = ctx.monitor.as_ref()
        {
            monitor.generation_started(&ctx.req_id);
        }
        let remaining = MAX_HTTP_ERROR_BODY_BYTES - body.len();
        body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
        if chunk.len() > remaining {
            break true;
        }
    };

    // At an interrupted body, only an intact, compatible JSON envelope or
    // delimited SSE failure can refine the already received HTTP head.
    let status = response.status().as_u16();
    let agrees = |payload: &serde_json::Value| {
        let status_hint = super::events::numeric_status(payload).or_else(|| {
            super::events::event_error(payload).and_then(super::events::numeric_status)
        });
        status_hint.is_none_or(|hint| hint == u64::from(status))
            && super::events::classify_event_failure(payload).is_none_or(|failure| {
                failure.status == status
                    || (status_hint.is_none()
                        && failure.kind == super::events::CodexFailureKind::Unknown)
            })
    };
    if !capped
        && let Ok(payload) = serde_json::from_slice::<serde_json::Value>(&body)
        && payload.is_object()
        && agrees(&payload)
    {
        return (body, true);
    }
    let failure = decoder
        .push(&body)
        .ok()
        .into_iter()
        .flatten()
        .filter_map(|frame| frame.payload)
        .find(super::events::event_is_terminal)
        .filter(|payload| {
            super::events::classify_event_failure(payload).is_some() && agrees(payload)
        });
    body.clear();
    if let Some(payload) = failure {
        body.extend(encode_sse_event(None, &payload.to_string()));
    }
    (body, true)
}

async fn forward_codex_events(
    mut first: Option<Result<serde_json::Value, CodexError>>,
    mut source: super::websocket::CodexWebSocketEventReceiver,
    tx: tokio::sync::mpsc::Sender<Result<serde_json::Value, CodexError>>,
) -> bool {
    loop {
        let item = match first.take() {
            Some(item) => Some(item),
            None => tokio::select! {
                biased;
                _ = tx.closed() => return false,
                item = source.recv() => item,
            },
        };
        let Some(item) = item else {
            return true;
        };
        let terminal =
            item.as_ref().is_err() || item.as_ref().is_ok_and(super::websocket::is_terminal_event);
        if tx.send_bounded(item).await.is_err() {
            return false;
        }
        if terminal {
            // A consumer can close immediately after a delivered terminal.
            // Do not mistake that close for a failed relay delivery.
            return true;
        }
    }
}

fn response_headers(resp: &reqwest::Response) -> Vec<(String, String)> {
    resp.headers()
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_str().unwrap_or("").to_string()))
        .collect()
}

fn response_retry_after(headers: &[(String, String)]) -> Option<&str> {
    headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("retry-after"))
        .map(|(_, value)| value.as_str())
}

fn codex_event_failure_error(failure: super::events::CodexEventFailure) -> CodexError {
    CodexError {
        status: failure.status,
        message: failure.message.clone(),
        detail: Some(failure.message),
        retry_after: failure.retry_after,
        usage_limit: None,
        origin: CodexErrorOrigin::Http,
    }
}

pub(super) fn codex_usage_limit_error(
    limit: CodexUsageLimit,
    origin: CodexErrorOrigin,
) -> CodexError {
    CodexError {
        status: 429,
        message: limit.message.clone(),
        detail: Some(limit.message.clone()),
        retry_after: None,
        usage_limit: Some(Box::new(limit)),
        origin,
    }
}

fn presemantic_limit_error(origin: CodexErrorOrigin) -> CodexError {
    CodexError {
        status: 502,
        message: "Codex pre-semantic structural event limit exceeded".to_string(),
        detail: Some("codex_presemantic_limit".to_string()),
        retry_after: None,
        usage_limit: None,
        origin: match origin {
            CodexErrorOrigin::Http => CodexErrorOrigin::HttpProtocol,
            _ => CodexErrorOrigin::WebSocketProtocol,
        },
    }
}

fn retryable_http_stream_error(error: &CodexError) -> bool {
    if error.origin.is_protocol_rejection() {
        return false;
    }
    if error.usage_limit.is_some() {
        return false;
    }
    if should_retry_codex_status(error.status) || is_retryable_transport_error(error) {
        return true;
    }
    if error.status != 0 {
        return false;
    }
    if error.detail.as_deref() == Some("http_response_sse") {
        return error.message != "Codex SSE frame exceeds the size limit";
    }
    let message = error.message.to_ascii_lowercase();
    message.contains("ended before a terminal response event")
        || message.contains("ended with an incomplete frame")
}

#[allow(clippy::too_many_arguments)]
fn log_http_stream_end(
    log: &crate::logging::Logger,
    message: &str,
    req_id: &str,
    started_at: Instant,
    body_bytes: u64,
    body_chunks: u64,
    event_count: u64,
    error: Option<&str>,
    terminal_outcome: Option<&str>,
) {
    let mut fields = serde_json::Map::from_iter([
        ("reqId".to_string(), serde_json::json!(req_id)),
        ("transport".to_string(), serde_json::json!("http")),
        (
            "phase".to_string(),
            serde_json::json!(if terminal_outcome.is_some() {
                "upstream_terminal"
            } else {
                "upstream_stream"
            }),
        ),
        (
            "outcome".to_string(),
            serde_json::json!(terminal_outcome.unwrap_or(
                if message == "codex_http_stream_dropped" {
                    "cancelled"
                } else {
                    "failed"
                }
            )),
        ),
        ("bodyBytes".to_string(), serde_json::json!(body_bytes)),
        ("bodyChunks".to_string(), serde_json::json!(body_chunks)),
        ("eventCount".to_string(), serde_json::json!(event_count)),
        (
            "ms".to_string(),
            serde_json::json!(started_at.elapsed().as_millis()),
        ),
    ]);
    if let Some(error) = error {
        fields.insert("error".to_string(), serde_json::json!(error));
    }
    match message {
        "codex_http_stream_completed" => log.info(message, Some(fields)),
        _ => log.warn(message, Some(fields)),
    }
}

fn write_codex_http_request_capture(
    traffic: &TrafficCapture,
    url: &str,
    headers: &http::HeaderMap,
    body_json: &str,
) {
    let body = serde_json::from_str(body_json).unwrap_or_else(|_| {
        serde_json::json!({
            "unparseable": true,
            "bytes": body_json.len(),
        })
    });
    traffic.write_json("020-upstream-request", &body);
    traffic.write_json(
        "021-upstream-request-metadata",
        &serde_json::json!({
            "provider": "codex",
            "transport": "http",
            "url": url,
            "method": "POST",
            "headers": headers_to_json(headers),
            "size": summarize_json_request_size(&body, body_json),
        }),
    );
}

fn write_live_upstream_response_headers(
    traffic: &TrafficCapture,
    response: &reqwest::Response,
    elapsed: Duration,
) {
    traffic.write_json(
        "030-upstream-response-headers",
        &serde_json::json!({
            "status": response.status().as_u16(),
            "elapsedMs": elapsed.as_millis(),
            "headers": headers_to_json(response.headers()),
        }),
    );
}

fn write_upstream_response_capture(
    traffic: &TrafficCapture,
    status: u16,
    elapsed: Duration,
    headers: &[(String, String)],
    body: &[u8],
) {
    write_upstream_response_headers_capture(traffic, status, elapsed, headers);
    if status >= 400 {
        traffic.write_text("031-upstream-error-body", &String::from_utf8_lossy(body));
    } else {
        traffic.write_bytes("032-upstream-response-body.sse", body);
        write_codex_sse_event_capture(traffic, body);
    }
}

fn write_upstream_response_headers_capture(
    traffic: &TrafficCapture,
    status: u16,
    elapsed: Duration,
    headers: &[(String, String)],
) {
    traffic.write_json(
        "030-upstream-response-headers",
        &serde_json::json!({
            "status": status,
            "elapsedMs": elapsed.as_millis(),
            "headers": headers_to_json_from_pairs(headers),
        }),
    );
}

fn write_codex_http_sse_event_capture(
    traffic: &TrafficCapture,
    event: Option<&str>,
    payload: &serde_json::Value,
) {
    let mut payload = payload.clone();
    if let Some(event) = event
        && let Some(object) = payload.as_object_mut()
    {
        object
            .entry("_sse_event")
            .or_insert_with(|| serde_json::json!(event));
    }
    traffic.write_json_event("040-upstream-event", &payload);
}

fn write_codex_sse_event_capture(traffic: &TrafficCapture, body: &[u8]) {
    for event in parse_sse_events(body) {
        if event.data == "[DONE]" {
            traffic.write_json_event(
                "040-upstream-event",
                &serde_json::json!({
                    "event": event.event,
                    "data": "[DONE]",
                }),
            );
            continue;
        }

        match serde_json::from_str::<serde_json::Value>(&event.data) {
            Ok(mut value) => {
                if let Some(name) = event.event
                    && let Some(obj) = value.as_object_mut()
                {
                    obj.entry("_sse_event").or_insert(serde_json::json!(name));
                }
                traffic.write_json_event("040-upstream-event", &value);
            }
            Err(_) => {
                traffic.write_json_event(
                    "040-upstream-event",
                    &serde_json::json!({
                        "unparseable": true,
                        "dataBytes": event.data.len(),
                    }),
                );
            }
        }
    }
}

fn headers_to_json(headers: &http::HeaderMap) -> serde_json::Value {
    let mut out = serde_json::Map::new();
    for (key, value) in headers.iter() {
        out.insert(
            key.to_string(),
            serde_json::Value::String(value.to_str().unwrap_or("").to_string()),
        );
    }
    serde_json::Value::Object(out)
}

fn headers_to_json_from_pairs(headers: &[(String, String)]) -> serde_json::Value {
    let mut out = serde_json::Map::new();
    for (key, value) in headers {
        out.insert(key.clone(), serde_json::Value::String(value.clone()));
    }
    serde_json::Value::Object(out)
}

fn summarize_json_request_size(body: &serde_json::Value, body_json: &str) -> serde_json::Value {
    serde_json::json!({
        "bytes": body_json.len(),
        "inputCount": body
            .get("input")
            .and_then(|v| v.as_array())
            .map(|items| items.len()),
        "toolCount": body
            .get("tools")
            .and_then(|v| v.as_array())
            .map(|items| items.len()),
    })
}

fn auth_refresh_error(err: anyhow::Error) -> CodexError {
    CodexError {
        status: 401,
        message: "Unauthorized".to_string(),
        detail: Some(err.to_string()),
        retry_after: None,
        usage_limit: None,
        origin: CodexErrorOrigin::Auth,
    }
}

fn authoritative_http_terminal(
    payload: &serde_json::Value,
    for_messages: bool,
    semantic_output_forwarded: bool,
) -> bool {
    super::events::classify_event_failure(payload).is_some_and(|failure| {
        if for_messages {
            // Retryability matters only until output from this attempt has escaped.
            semantic_output_forwarded || !failure.retryable()
        } else {
            failure.kind == super::events::CodexFailureKind::Permanent
        }
    })
}

fn refines_http_context_limit(status: u16, failure: &super::events::CodexEventFailure) -> bool {
    status == 400
        && failure.status == 413
        && failure
            .explicit_status
            .is_none_or(|status| matches!(status, 400 | 413))
        && [failure.code.as_deref(), failure.error_type.as_deref()]
            .contains(&Some("context_length_exceeded"))
}

fn retain_http_rejection_evidence(body: &mut Vec<u8>, status: u16, body_incomplete: bool) {
    if body.is_empty()
        || (!body_incomplete && serde_json::from_slice::<serde_json::Value>(body).is_ok())
    {
        return;
    }

    let mut decoder = HttpSseDecoder::ignoring_whitespace_data();
    let frames = decoder.push(body).unwrap_or_default();
    let complete = !body_incomplete && decoder.pending_error.is_none() && decoder.finish().is_ok();
    body.clear();
    let Some(payload) = frames
        .into_iter()
        .filter_map(|frame| frame.payload)
        .find(super::events::event_is_terminal)
    else {
        return;
    };
    let Some(failure) = super::events::classify_event_failure(&payload) else {
        return;
    };
    let agrees = failure.status == status
        && failure
            .explicit_status
            .is_none_or(|explicit| explicit == status);
    let quota = super::events::usage_limit_from_event(&payload).is_some();
    let overload = (500..600).contains(&status)
        && failure.kind == super::events::CodexFailureKind::Overloaded
        && failure.status == 529
        && (failure.explicit_status == Some(529)
            || failure.code.is_some()
            || failure.error_type.is_some());
    // Only completed frames are evidence. A subsequent truncated frame does
    // not undo a compatible, definitive refusal (including a 400 refined to
    // 413), or its retry delay. The HTTP head still gates permission to retry.
    let retain = if quota {
        agrees
    } else if refines_http_context_limit(status, &failure) {
        true
    } else if !failure.retryable() {
        complete || (agrees && failure.kind == super::events::CodexFailureKind::Permanent)
    } else {
        should_retry_codex_status(status)
            && (agrees || overload)
            && (complete || failure.retry_after.is_some())
    };
    if retain {
        body.extend(encode_sse_event(None, &payload.to_string()));
    }
}

fn first_complete_http_terminal(body: &[u8]) -> Option<DecodedHttpSseEvent> {
    HttpSseDecoder::ignoring_whitespace_data()
        .push(body)
        .ok()?
        .into_iter()
        .find(|frame| {
            frame
                .payload
                .as_ref()
                .is_some_and(super::events::event_is_terminal)
        })
}

fn successful_http_terminal_failure(
    payload: &serde_json::Value,
    headers: &[(String, String)],
) -> Option<CodexRequestFailure> {
    let origin = CodexErrorOrigin::BufferedHttp;
    if let Some(limit) = super::events::usage_limit_from_event_with_headers(payload, headers) {
        return Some(CodexRequestFailure {
            error: codex_usage_limit_error(limit, origin),
            retryable: false,
        });
    }
    let mut failure = super::events::classify_event_failure(payload)?;
    attach_failure_headers(&mut failure, headers);
    let retryable = failure.retryable();
    let mut error = codex_event_failure_error(failure);
    error.origin = origin;
    Some(CodexRequestFailure { error, retryable })
}

fn normalized_response_failure(
    response: &CodexResponse,
) -> Option<super::events::CodexEventFailure> {
    // Preserve the typed event even when WebSocket has projected a non-2xx
    // status; that projection must never replace Unknown/Permanent with 500 retry.
    let mut failure =
        if let Ok(mut payload) = serde_json::from_slice::<serde_json::Value>(&response.body) {
            if !(200..300).contains(&response.status)
                && let Some(object) = payload.as_object_mut()
            {
                object.insert("type".to_string(), serde_json::json!("error"));
                object.insert("status".to_string(), serde_json::json!(response.status));
            }
            super::events::classify_event_failure(&payload)
        } else {
            super::events::first_event_failure(&response.body).map(|mut failure| {
                if response.transport == ActualTransport::Http
                    && !(200..300).contains(&response.status)
                    && !refines_http_context_limit(response.status, &failure)
                {
                    // Except for a typed context-limit failure refining 400 to
                    // 413, the rejection head remains the downstream status.
                    failure.status = response.status;
                }
                failure
            })
        };
    if failure.is_none() && !(200..300).contains(&response.status) {
        failure = super::events::classify_event_failure(&serde_json::json!({
            "type":"error", "status":response.status,
            "message":codex_status_error_message(&response.body).unwrap_or_else(|| format!("Upstream Codex request failed with status {}",response.status))
        }));
    }
    if let Some(failure) = failure.as_mut() {
        attach_failure_headers(failure, &response.headers);
    }
    failure
}

fn attach_failure_headers(
    failure: &mut super::events::CodexEventFailure,
    headers: &[(String, String)],
) {
    failure.retry_after = response_retry_after(headers)
        .map(str::to_owned)
        .or_else(|| failure.retry_after.take());
    failure.request_id = failure.request_id.take().or_else(|| {
        headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case("x-request-id"))
            .map(|(_, value)| value.clone())
    });
}

fn response_failure_is_retryable(
    response: &CodexResponse,
    failure: &super::events::CodexEventFailure,
) -> bool {
    // Body evidence may veto a retry, but cannot authorize replay of a POST
    // whose HTTP head rejected it with a non-retryable status.
    failure.retryable()
        && (response.transport != ActualTransport::Http
            || (200..300).contains(&response.status)
            || should_retry_codex_status(response.status))
}

fn codex_response_failure(response: &CodexResponse) -> Option<CodexRequestFailure> {
    let origin = match response.transport {
        ActualTransport::Http => CodexErrorOrigin::BufferedHttp,
        ActualTransport::WebSocket => CodexErrorOrigin::BufferedWebSocket,
    };
    if let Some(limit) = super::events::usage_limit_from_response(&response.body, &response.headers)
    {
        return Some(CodexRequestFailure {
            error: codex_usage_limit_error(limit, origin),
            retryable: false,
        });
    }
    let failure = normalized_response_failure(response)?;
    let retryable = response_failure_is_retryable(response, &failure);
    let mut error = codex_event_failure_error(failure);
    error.origin = origin;
    Some(CodexRequestFailure { error, retryable })
}

fn codex_status_failure(response: CodexResponse) -> CodexRequestFailure {
    codex_response_failure(&response).unwrap_or_else(|| CodexRequestFailure {
        error: CodexError {
            origin: match response.transport {
                ActualTransport::Http => CodexErrorOrigin::BufferedHttp,
                ActualTransport::WebSocket => CodexErrorOrigin::BufferedWebSocket,
            },
            ..CodexError::new(
                response.status,
                codex_status_error_message(&response.body).unwrap_or_else(|| {
                    format!(
                        "Upstream Codex request failed with status {}",
                        response.status
                    )
                }),
            )
        },
        retryable: false,
    })
}

#[cfg(test)]
fn codex_status_error(response: CodexResponse) -> CodexError {
    codex_status_failure(response).error
}

fn write_buffered_failure_diagnostics(
    traffic: &TrafficCapture,
    request_id: &str,
    response: &CodexResponse,
) {
    let source = match response.transport {
        ActualTransport::Http => "buffered_http",
        ActualTransport::WebSocket => "buffered_websocket",
    };
    let mut semantic_output_seen = false;
    let mut record = |payload: &serde_json::Value| {
        if let Some(failure) = super::events::classify_event_failure(payload) {
            traffic.write_json(
                "060-codex-event-error",
                &failure.diagnostics(
                    source,
                    "event_failure",
                    Some(request_id),
                    payload.get("type").and_then(serde_json::Value::as_str),
                    semantic_output_seen,
                ),
            );
        }
        semantic_output_seen |= super::events::classify_stream_event(payload)
            == super::events::CodexStreamEventKind::Semantic;
    };
    if response.body.len() <= MAX_HTTP_SSE_FRAME_BYTES
        && let Ok(mut payload) = serde_json::from_slice::<serde_json::Value>(&response.body)
    {
        if response.status >= 400
            && let Some(object) = payload.as_object_mut()
        {
            object.insert("type".to_string(), serde_json::json!("error"));
            object.insert("status".to_string(), serde_json::json!(response.status));
            if let Some((_, value)) = response
                .headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case("x-request-id"))
            {
                object
                    .entry("request_id".to_string())
                    .or_insert_with(|| serde_json::json!(value));
            }
        }
        record(&payload);
    } else {
        visit_bounded_diagnostic_sse_payloads(&response.body, record);
    }
}

// Diagnostics can resume at a blank line after malformed or oversized input.
// This pass borrows each frame and measures all of its wire bytes before decoding.
fn visit_bounded_diagnostic_sse_payloads(body: &[u8], mut visit: impl FnMut(&serde_json::Value)) {
    let mut frame_start = 0;
    let mut line_start = 0;
    for (line_end, &byte) in body.iter().enumerate() {
        if !matches!(byte, b'\r' | b'\n') || line_end < line_start {
            continue;
        }
        let blank_line = line_end == line_start;
        let crlf = byte == b'\r' && body.get(line_end + 1) == Some(&b'\n');
        line_start = line_end + 1 + usize::from(crlf);
        if blank_line {
            let frame = &body[frame_start..line_end];
            frame_start = line_start;
            if !frame.is_empty()
                && frame.len() <= MAX_HTTP_SSE_FRAME_BYTES
                && let Ok(Some(event)) =
                    decode_http_sse_frame(frame, HttpSseEmptyData::IgnoreWhitespace)
                && let Some(payload) = event.payload.as_ref()
            {
                visit(payload);
            }
        }
    }
}

fn codex_status_error_message(body: &[u8]) -> Option<String> {
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|value| {
            [
                value.pointer("/error/detail"),
                value.get("detail"),
                value.pointer("/error/message"),
                value.get("message"),
            ]
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_str)
            .find(|message| !message.trim().is_empty())
            .map(super::events::sanitize_error_message)
        })
        .or_else(|| {
            parse_sse_events(body).into_iter().find_map(|event| {
                let payload = serde_json::from_str::<serde_json::Value>(&event.data).ok()?;
                super::events::classify_event_failure(&payload).map(|failure| failure.message)
            })
        })
}

fn should_retry_codex_status(status: u16) -> bool {
    should_retry_status(status) || status == 529
}

fn codex_error_origin_name(origin: CodexErrorOrigin) -> &'static str {
    match origin {
        CodexErrorOrigin::Http => "http",
        CodexErrorOrigin::WebSocket => "websocket",
        CodexErrorOrigin::WebSocketHandshake => "websocket_handshake",
        CodexErrorOrigin::Auth => "auth",
        CodexErrorOrigin::BufferedHttp => "buffered_http",
        CodexErrorOrigin::BufferedWebSocket => "buffered_websocket",
        CodexErrorOrigin::HttpProtocol => "http_protocol",
        CodexErrorOrigin::WebSocketProtocol => "websocket_protocol",
    }
}

fn log_buffered_retry(
    ctx: &RequestContext,
    transport: crate::config::CodexTransport,
    failed_attempt: u32,
    delay_ms: u64,
    status: u16,
    origin: &str,
    reason: &str,
) {
    let mut fields = serde_json::Map::new();
    fields.insert("reqId".into(), serde_json::json!(ctx.req_id));
    fields.insert("transport".into(), serde_json::json!(transport.as_str()));
    fields.insert("failedAttempt".into(), serde_json::json!(failed_attempt));
    fields.insert("nextAttempt".into(), serde_json::json!(failed_attempt + 1));
    fields.insert(
        "maxAttempts".into(),
        serde_json::json!(MAX_BUFFERED_TRANSPORT_ATTEMPTS),
    );
    fields.insert("delayMs".into(), serde_json::json!(delay_ms));
    fields.insert("status".into(), serde_json::json!(status));
    fields.insert("origin".into(), serde_json::json!(origin));
    fields.insert("reason".into(), serde_json::json!(reason));
    create_logger("codex").warn("buffered_transport_retry", Some(fields));
}

fn log_buffered_retry_exhausted(
    ctx: &RequestContext,
    transport: crate::config::CodexTransport,
    status: u16,
    origin: &str,
    reason: &str,
) {
    let mut fields = serde_json::Map::new();
    fields.insert("reqId".into(), serde_json::json!(ctx.req_id));
    fields.insert("transport".into(), serde_json::json!(transport.as_str()));
    fields.insert(
        "attempts".into(),
        serde_json::json!(MAX_BUFFERED_TRANSPORT_ATTEMPTS),
    );
    fields.insert("status".into(), serde_json::json!(status));
    fields.insert("origin".into(), serde_json::json!(origin));
    fields.insert("reason".into(), serde_json::json!(reason));
    create_logger("codex").warn("buffered_transport_retry_exhausted", Some(fields));
}

/// Messages needs only the typed quota fields. Ingress has already published
/// the raw snapshot; move the one variable-size field without cloning it.
fn into_http_messages_quota(mut event: serde_json::Value) -> Option<serde_json::Value> {
    use serde_json::Value;

    event.get("rate_limits")?.as_object()?;
    let plan = event
        .get_mut("plan_type")
        .filter(|plan| plan.is_string())
        .map(Value::take);
    let limits = super::translate::reducer::parse_codex_rate_limits(&event);
    if plan.is_none() && limits.is_none() {
        return None;
    }
    let mut quota =
        serde_json::json!({"type":"codex.rate_limits","rate_limits":limits.unwrap_or_default()});
    if let Some(plan) = plan {
        quota["plan_type"] = plan;
    }
    Some(quota)
}

fn is_retryable_transport_error(err: &CodexError) -> bool {
    if err.origin.is_protocol_rejection() || is_missing_append_parent(err) {
        return false;
    }
    if err.detail.as_deref() == Some(super::websocket::WEBSOCKET_AMBIGUOUS_WRITE_DETAIL) {
        return false;
    }
    // Running out of patience for the response headers is not a transport
    // failure. The request reached Codex, which is holding the head while the
    // model reasons, so re-sending it starts that reasoning again from scratch
    // and the new attempt runs out of time exactly like the last one. Wait
    // longer with CCP_CODEX_HEADER_TIMEOUT_MS instead.
    if matches!(
        err.detail.as_deref(),
        Some(HTTP_RESPONSE_HEADERS_DETAIL | HTTP_PROXY_AUTH_REQUIRED_DETAIL)
    ) {
        return false;
    }
    if err.origin == CodexErrorOrigin::WebSocketHandshake {
        if err.detail.as_deref() == Some(super::websocket::WEBSOCKET_PROXY_TUNNEL_REJECTED_DETAIL) {
            return false;
        }
        return err.status == 0 || should_retry_codex_status(err.status);
    }
    if err.detail.as_deref() == Some("websocket_pre_request") {
        return err.status == 0 || should_retry_codex_status(err.status);
    }
    if matches!(
        err.detail.as_deref(),
        Some(
            super::websocket::WEBSOCKET_KEEPALIVE_FAILURE_DETAIL
                | super::websocket::WEBSOCKET_MISSING_TERMINAL_DETAIL
        )
    ) {
        return true;
    }
    if err.status != 0 {
        return false;
    }

    let message = err.message.to_ascii_lowercase();
    message.contains("timed out waiting")
        || message.contains("transport error")
        || message.contains("connection reset")
        || message.contains("connection closed")
        || message.contains("timed out")
        || message.contains("econnreset")
        || message.contains("etimedout")
        || message.contains("broken pipe")
        || message.contains("epipe")
}

fn is_http_proxy_auth_required(err: &reqwest::Error) -> bool {
    use hyper_util::client::legacy::connect::{HttpConnector, proxy::Tunnel};
    use std::error::Error as _;

    // hyper-util does not re-export TunnelError, but exposes it as Tunnel's
    // Service error. Its concrete type does not depend on the inner connector.
    type ConnectError = <Tunnel<HttpConnector> as tower::Service<http::Uri>>::Error;
    let mut source = err.source();
    while let Some(cause) = source {
        if matches!(
            cause.downcast_ref::<ConnectError>(),
            Some(ConnectError::ProxyAuthRequired)
        ) {
            return true;
        }
        source = cause.source();
    }
    false
}

fn is_retryable_reqwest_error(err: &reqwest::Error) -> bool {
    if err.is_timeout() || err.is_connect() {
        return true;
    }
    let msg = err.to_string().to_lowercase();
    msg.contains("connection reset")
        || msg.contains("connection closed")
        || msg.contains("econnreset")
        || msg.contains("etimedout")
        || msg.contains("epipe")
}

fn is_refreshable_unauthorized(err: &CodexError) -> bool {
    err.status == 401
        && err.origin != CodexErrorOrigin::Auth
        && !super::websocket::is_proxy_tunnel_refusal(err)
}

fn should_refresh_after_unauthorized(
    result: &Result<OwnerAwareCodexResponse, CodexError>,
    auth_refresh_attempted: bool,
    transport: crate::config::CodexTransport,
) -> bool {
    if auth_refresh_attempted {
        return false;
    }
    match result {
        Ok(response) => response.status == 401,
        Err(err) => {
            is_refreshable_unauthorized(err)
                && (err.origin != CodexErrorOrigin::WebSocketHandshake
                    || transport == crate::config::CodexTransport::WebSocket)
        }
    }
}

fn should_fallback_to_http(err: &CodexError) -> bool {
    err.origin == CodexErrorOrigin::WebSocketHandshake
        && !is_missing_append_parent(err)
        && err.status != http::StatusCode::PROXY_AUTHENTICATION_REQUIRED.as_u16()
        // A transient CONNECT interruption can retry WebSocket but must not
        // switch transports, just like an explicit CONNECT rejection.
        && !matches!(
            err.detail.as_deref(),
            Some(
                super::websocket::WEBSOCKET_PROXY_TUNNEL_REJECTED_DETAIL
                    | super::websocket::WEBSOCKET_PROXY_TUNNEL_INTERRUPTED_DETAIL
            )
        )
}

fn should_recover_append(
    err: &CodexError,
    continuation: Option<&super::continuation::ContinuationReservation>,
) -> bool {
    // Dropping the parent also spends this one-shot recovery: subsequent
    // errors on the full request go to their own policy, not another append.
    continuation.is_some_and(|reservation| reservation.candidate().previous_response_id.is_some())
        && append_recovery_cause(err).is_some()
}

fn full_context_continuation(
    continuation: Option<&super::continuation::ContinuationReservation>,
) -> Option<super::continuation::ContinuationReservation> {
    continuation.map(super::continuation::ContinuationReservation::full_context_retry)
}

fn abort_live_continuation(continuation: Option<&super::continuation::ContinuationReservation>) {
    if let Some(continuation) = continuation {
        super::continuation::abort_continuation_for_owner(continuation);
    }
}

fn abort_abandoned_live_continuation(
    continuation: Option<&super::continuation::ContinuationReservation>,
    socket_id_publisher: &super::websocket::CodexWebSocketSocketIdPublisher,
) {
    if !socket_id_publisher.is_provider_retry_handoff() {
        abort_live_continuation(continuation);
    }
}

fn invalidate_live_continuation_pool(
    continuation: Option<&super::continuation::ContinuationReservation>,
) {
    let Some(continuation) = continuation else {
        return;
    };
    let Some(owner) = websocket_pool_owner(Some(continuation)) else {
        return;
    };
    super::websocket::invalidate_codex_websocket_pool_turn_for_owner(owner, continuation.turn_id());
}

#[cfg(test)]
fn event_closes_live_retry_window(payload: &serde_json::Value) -> bool {
    super::events::event_commits_output(payload)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AppendRecoveryCause {
    MissingParent,
    LostTransport,
}

fn append_recovery_cause(err: &CodexError) -> Option<AppendRecoveryCause> {
    use super::websocket::{
        WEBSOCKET_CONTINUATION_SOCKET_MISSING_DETAIL, WEBSOCKET_KEEPALIVE_FAILURE_DETAIL,
        WEBSOCKET_MISSING_TERMINAL_DETAIL, WEBSOCKET_RESPONSE_START_TIMEOUT_DETAIL,
    };
    match err.detail.as_deref()? {
        "previous_response_not_found" | WEBSOCKET_CONTINUATION_SOCKET_MISSING_DETAIL => {
            Some(AppendRecoveryCause::MissingParent)
        }
        WEBSOCKET_RESPONSE_START_TIMEOUT_DETAIL
        | WEBSOCKET_MISSING_TERMINAL_DETAIL
        | WEBSOCKET_KEEPALIVE_FAILURE_DETAIL => Some(AppendRecoveryCause::LostTransport),
        _ => None,
    }
}

pub(super) fn is_missing_append_parent(err: &CodexError) -> bool {
    append_recovery_cause(err) == Some(AppendRecoveryCause::MissingParent)
}

fn websocket_pool_owner(
    continuation: Option<&super::continuation::ContinuationReservation>,
) -> Option<&ContinuationOwner> {
    let continuation = continuation?;
    if !continuation.pool_enabled() {
        return None;
    }
    continuation.owner()
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn diagnostic_outcomes_distinguish_http_terminal_failure_from_completion() {
        for (terminal, outcome) in [
            (
                serde_json::json!({"type":"response.completed","response":{"status":"completed"}}),
                "completed",
            ),
            (
                serde_json::json!({"type":"response.failed","response":{"status":"failed","error":{"code":"server_error"}}}),
                "failed",
            ),
            (
                serde_json::json!({"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}),
                "incomplete",
            ),
            (
                serde_json::json!({"type":"response.done","response":{"status":"failed"}}),
                "failed",
            ),
            (
                serde_json::json!({"type":"response.completed","response":{"status":"cancelled"}}),
                "cancelled",
            ),
            (
                serde_json::json!({"type":"error","error":{"code":"server_error"}}),
                "failed",
            ),
            (
                serde_json::json!({"type":"response.completed","response":{"status":"completed","error":{"code":"server_error"}}}),
                "failed",
            ),
            (serde_json::Value::Null, "failed"),
        ] {
            let writer = crate::logging::writer::FixtureWriter::new();
            let _scope = writer.enter();
            let temp = tempfile::tempdir().unwrap();
            let settings =
                crate::config::CodexRequestSettings::for_env(std::collections::HashMap::from([
                    ("CCP_CONFIG_DIR".into(), temp.path().display().to_string()),
                    ("XDG_STATE_HOME".into(), temp.path().display().to_string()),
                ]));
            let path = settings.clone().sync_scope(crate::logging::log_file);
            let is_terminal = !terminal.is_null();
            settings.scope(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let expected_terminal = terminal.clone();
                let server = tokio::spawn(async move {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    read_http_request(&mut stream).await;
                    // Commit output first so a terminal error cannot be transparently retried.
                    let mut body = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"private-output\"}\n\n".to_string();
                    if !terminal.is_null() { body.push_str(&format!("data: {terminal}\n\n")); }
                    stream.write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
                });
                let client = Arc::new(authenticated_http_test_client(format!("http://{addr}/responses")));
                let mut events = client.stream_codex_http_events(&buffered_test_request(), &http_test_context()).await.unwrap();
                let mut received = Vec::new();
                let mut read_error = false;
                while let Some(event) = events.recv().await {
                    match event { Ok(event) => received.push(event), Err(_) => read_error = true }
                }
                if is_terminal { assert_eq!(received.last(), Some(&expected_terminal)); }
                assert_eq!(read_error, !is_terminal);
                server.await.unwrap();
            }).await;
            writer.flush();
            let records: Vec<serde_json::Value> = std::fs::read_to_string(path)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            let record = records
                .iter()
                .find(|r| {
                    r["msg"]
                        == if is_terminal {
                            "codex_http_stream_completed"
                        } else {
                            "codex_http_stream_failed"
                        }
                })
                .expect("stream-end diagnostics missing");
            assert_eq!(record["fields"]["reqId"], "http-body-test");
            assert_eq!(
                record["fields"]["phase"],
                if is_terminal {
                    "upstream_terminal"
                } else {
                    "upstream_stream"
                }
            );
            assert_eq!(record["fields"]["outcome"], outcome);
            assert_eq!(record["fields"]["transport"], "http");
            assert_eq!(
                record["fields"]["eventCount"],
                if is_terminal { 2 } else { 1 }
            );
            assert!(!record.to_string().contains("private-output"));
        }
    }

    #[tokio::test]
    async fn dropping_consumer_during_reused_turn_closes_socket_promptly() {
        let _registry =
            super::super::continuation::lock_continuation_registry_for_async_tests().await;
        let _pool = super::super::websocket::lock_codex_websocket_pool_for_tests().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/responses", listener.local_addr().unwrap());
        let (request_sent_tx, request_sent_rx) = tokio::sync::oneshot::channel();
        let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(async move {
            let (io, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(io).await.unwrap();
            next_websocket_json(&mut websocket).await;
            send_completed_websocket_response(&mut websocket, "first").await;
            next_websocket_json(&mut websocket).await;
            request_sent_tx.send(()).unwrap();
            // Withhold the next response on the reused socket.
            assert!(websocket.next().await.is_none_or(|frame| frame.is_err()));
            closed_tx.send(()).unwrap();
        });
        let client = Arc::new(authenticated_http_test_client(endpoint));
        let owner = ContinuationOwner::Main("warm-turn-cancel".into());
        let body = buffered_test_request();
        let reservation =
            super::super::continuation::reserve_owner_request(Some(&owner), &body, false, true);
        let mut first = client
            .stream_codex_websocket_events_for_owner(
                &body,
                &http_test_context(),
                Some(&reservation),
            )
            .await
            .unwrap();
        while first.recv().await.is_some() {}
        first.accept_terminal();
        drop(first);
        let reservation =
            super::super::continuation::reserve_owner_request(Some(&owner), &body, false, true);
        let second = client
            .stream_codex_websocket_events_for_owner(
                &body,
                &http_test_context(),
                Some(&reservation),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), request_sent_rx)
            .await
            .unwrap()
            .unwrap();
        drop(second);
        tokio::time::timeout(Duration::from_secs(1), closed_rx)
            .await
            .expect("consumer cancellation must close the reused active socket promptly")
            .unwrap();
        assert!(!super::super::continuation::is_current_turn_for_owner(
            &reservation
        ));
        peer.await.unwrap();
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum AutoHandoff {
        Cancelled,
        Delivered,
        NewerTurn,
    }

    async fn assert_auto_socket_id_handoff(outcome: AutoHandoff) {
        use super::super::{continuation, websocket};

        let _registry = continuation::lock_continuation_registry_for_async_tests().await;
        let _pool = websocket::lock_codex_websocket_pool_for_tests().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/responses", listener.local_addr().unwrap());
        let (complete, terminal_permitted) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(async move {
            use tokio_tungstenite::tungstenite::Message;
            let (io, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(io).await.unwrap();
            assert_eq!(
                next_websocket_json(&mut ws).await["type"],
                "response.create"
            );
            ws.send(Message::Text(
                r#"{"type":"response.output_text.delta","delta":"visible"}"#.into(),
            ))
            .await
            .unwrap();
            terminal_permitted.await.unwrap();
            send_completed_websocket_response(&mut ws, "terminal").await;
            if outcome != AutoHandoff::Cancelled {
                assert_eq!(
                    next_websocket_json(&mut ws).await["type"],
                    "response.create"
                );
                send_completed_websocket_response(&mut ws, "replacement").await;
            }
            tokio::select! {
                biased;
                extra = listener.accept() => panic!("unexpected extra upstream: {extra:?}"),
                frame = ws.next() => assert!(frame.is_none_or(|frame| frame.is_err())),
            }
        });
        let client = Arc::new(authenticated_http_test_client(endpoint));
        let (ready, published) = tokio::sync::oneshot::channel();
        let (resume, permit) = tokio::sync::oneshot::channel();
        let (finished, coordinator) = tokio::sync::oneshot::channel();
        *client.live_socket_id_handoff.lock().unwrap() = Some(LiveSocketIdHandoff {
            ready,
            resume: permit,
            finished,
        });
        let owner = ContinuationOwner::Main("auto-id-handoff-cancel".into());
        let body = buffered_test_request();
        let reservation = continuation::reserve_owner_request(Some(&owner), &body, false, true);
        let (mut events, socket_id) = tokio::time::timeout(Duration::from_secs(8), async {
            let mut events = client
                .stream_codex_auto_events_for_owner(&body, &http_test_context(), Some(&reservation))
                .await
                .unwrap();
            assert_eq!(events.recv().await.unwrap().unwrap()["delta"], "visible");
            complete.send(()).unwrap();
            (events, published.await.unwrap())
        })
        .await
        .expect("visible output and internal socket publication");
        assert_eq!(events.socket_id(), None);
        assert_eq!(
            websocket::pooled_socket_id_for_tests(&owner),
            Some(socket_id)
        );
        let reuse = async |reservation: &continuation::ContinuationReservation| {
            let mut events = client
                .stream_codex_auto_events_for_owner(&body, &http_test_context(), Some(reservation))
                .await
                .unwrap();
            assert_eq!(
                events.recv().await.unwrap().unwrap()["response"]["id"],
                "replacement"
            );
            assert_eq!(events.socket_id(), Some(socket_id));
            events.accept_terminal();
        };
        let latest = tokio::time::timeout(Duration::from_secs(8), async {
            match outcome {
                AutoHandoff::Cancelled => {
                    assert!(resume.send(Some(events)).is_ok());
                    None
                }
                AutoHandoff::Delivered => {
                    assert!(resume.send(None).is_ok());
                    assert_eq!(
                        events.recv().await.unwrap().unwrap()["response"]["id"],
                        "terminal"
                    );
                    assert_eq!(events.socket_id(), Some(socket_id));
                    events.accept_terminal();
                    drop(events);
                    let latest =
                        continuation::reserve_owner_request(Some(&owner), &body, false, true);
                    reuse(&latest).await;
                    Some(latest)
                }
                AutoHandoff::NewerTurn => {
                    let latest =
                        continuation::reserve_owner_request(Some(&owner), &body, false, true);
                    reuse(&latest).await;
                    assert!(resume.send(Some(events)).is_ok());
                    Some(latest)
                }
            }
        })
        .await
        .expect("Auto terminal and reuse watchdog");
        tokio::time::timeout(Duration::from_secs(1), coordinator)
            .await
            .expect("Auto coordinator must finish promptly")
            .unwrap_err();
        let pooled = websocket::pooled_socket_id_for_tests(&owner);
        websocket::invalidate_pool_for_owner(&owner);
        assert_eq!(
            pooled,
            latest.as_ref().map(|_| socket_id),
            "Auto must remove only a cancelled turn's publication"
        );
        if let Some(latest) = latest {
            assert!(continuation::is_current_turn_for_owner(&latest));
            continuation::abort_continuation_for_owner(&latest);
        }
        tokio::time::timeout(Duration::from_secs(1), peer)
            .await
            .expect("cancelled socket must close promptly")
            .unwrap();
    }

    #[tokio::test]
    async fn auto_socket_id_handoff_cancellation_removes_unseen_publication() {
        assert_auto_socket_id_handoff(AutoHandoff::Cancelled).await;
    }

    #[tokio::test]
    async fn auto_socket_id_handoff_success_keeps_socket_reusable() {
        assert_auto_socket_id_handoff(AutoHandoff::Delivered).await;
    }

    #[tokio::test]
    async fn auto_socket_id_handoff_cancellation_preserves_newer_publication() {
        assert_auto_socket_id_handoff(AutoHandoff::NewerTurn).await;
    }

    #[tokio::test(start_paused = true)]
    async fn relay_cancellation_closes_silent_upstream() {
        let (source_tx, source) = tokio::sync::mpsc::channel(64);
        let (tx, downstream) = tokio::sync::mpsc::channel(64);
        let relay = tokio::spawn(forward_codex_events(None, source, tx));
        drop(downstream);
        tokio::task::yield_now().await;
        assert!(
            relay.is_finished(),
            "relay must observe consumer close during upstream read"
        );
        assert!(source_tx.is_closed());
        relay.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn relay_continuous_full_queue_expires_without_fabricated_terminal() {
        let (source_tx, source) = tokio::sync::mpsc::channel(64);
        let (tx, mut downstream) = tokio::sync::mpsc::channel(64);
        for _ in 0..64 {
            tx.send(Ok(
                serde_json::json!({"type":"response.output_text.delta","delta":"x"}),
            ))
            .await
            .unwrap();
        }
        source_tx
            .send(Ok(serde_json::json!({"type":"response.completed"})))
            .await
            .unwrap();
        let relay = tokio::spawn(forward_codex_events(None, source, tx));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(299)).await;
        assert!(!relay.is_finished());
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        assert!(
            relay.is_finished(),
            "continuous downstream stall must dispose relay"
        );
        assert!(source_tx.is_closed());
        while let Some(event) = downstream.recv().await {
            assert_eq!(event.unwrap()["type"], "response.output_text.delta");
        }
        relay.await.unwrap();
    }

    fn test_continuation(
        owner: Option<ContinuationOwner>,
        turn_id: Option<u64>,
        previous_response_id: Option<&str>,
        origin_socket_id: Option<u64>,
        disabled_reason: Option<&str>,
    ) -> super::super::continuation::ContinuationReservation {
        super::super::continuation::ContinuationReservation::new(
            super::super::continuation::ContinuationCandidate {
                turn_id,
                previous_response_id: previous_response_id.map(str::to_string),
                input_delta: None,
                input_delta_count: 1,
                disabled_reason: disabled_reason.map(str::to_string),
            },
            owner,
            origin_socket_id,
        )
    }

    #[test]
    fn wave4b_http_rejection_accepts_only_complete_and_concordant_partial_quota_evidence() {
        let error = br#"{"error":{"type":"usage_limit_reached","message":"fixture quota"}}"#;
        let sse = [b"data: ".as_slice(), error, b"\n\n"].concat();
        for (mut body, status, incomplete, expected) in [
            (error.to_vec(), 429, false, true),
            (sse.clone(), 429, false, true),
            (sse.clone(), 429, true, true),
            (sse.clone(), 403, true, false),
            (sse[..sse.len() - 1].to_vec(), 429, false, false),
            (error.to_vec(), 429, true, false),
        ] {
            retain_http_rejection_evidence(&mut body, status, incomplete);
            let quota = super::super::events::usage_limit_from_response(&body, &[]);
            assert_eq!(
                quota.is_some(),
                expected,
                "status={status}, incomplete={incomplete}"
            );
            if !expected {
                assert!(body.is_empty());
            }
        }
    }

    #[test]
    fn http_error_message_prefers_nonempty_detail_then_message() {
        assert_eq!(
            codex_status_error_message(
                br#"{"detail":"specific detail","message":"generic message"}"#
            )
            .as_deref(),
            Some("specific detail")
        );
        assert_eq!(
            codex_status_error_message(
                br#"{"error":{"message":"  "},"message":"synthetic message"}"#
            )
            .as_deref(),
            Some("synthetic message")
        );
    }

    #[test]
    fn normalizes_supported_proxy_urls() {
        assert_eq!(
            normalize_proxy_url("127.0.0.1:8080").as_deref(),
            Some("http://127.0.0.1:8080/")
        );
        assert_eq!(
            normalize_proxy_url("https://user:pass@proxy.example:8443").as_deref(),
            Some("https://user:pass@proxy.example:8443/")
        );
        for scheme in ["socks4", "socks4a"] {
            let proxy = format!("{scheme}://proxy.example:1080");
            assert_eq!(normalize_proxy_url(&proxy), Some(proxy));
        }
        for scheme in ["socks5", "socks5h"] {
            let proxy = format!("{scheme}://user:pass@proxy.example:1080");
            assert_eq!(normalize_proxy_url(&proxy), Some(proxy));
        }
    }

    #[test]
    fn rejects_malformed_or_unsupported_proxy_urls() {
        assert!(normalize_proxy_url("http://").is_none());
        assert!(normalize_proxy_url("ftp://proxy.example:21").is_none());
        assert!(normalize_proxy_url("socks4://user@proxy.example:1080").is_none());
        assert!(normalize_proxy_url("socks4a://user:pass@proxy.example:1080").is_none());
    }

    #[test]
    fn http_proxy_environment_validates_unused_rules_even_with_wildcard() {
        let values = [
            ("HTTPS_PROXY", "127.0.0.1:8080"),
            ("all_proxy", "http://"),
            ("no_proxy", "local.invalid, *"),
        ];
        let lookup = |name: &str| {
            values
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).into())
        };
        assert_eq!(
            ProxyEnvironment::from_lookup(lookup).err(),
            Some("ALL_PROXY")
        );
        let cgi = ProxyEnvironment::from_lookup(|name| {
            if name == "REQUEST_METHOD" {
                Some("GET".into())
            } else {
                lookup(name)
            }
        })
        .unwrap();
        assert_eq!(cgi.reqwest_rules().count(), 0);
    }

    #[test]
    fn blocking_oauth_proxy_rules_use_normalized_scheme_selection() {
        use super::super::auth::test_http;
        let explicit = test_http::spawn_mock_server("OAuth route", |request| {
            let authenticated = request.lines().any(|line| {
                line.split_once(':')
                    .is_some_and(|(name, _)| name.eq_ignore_ascii_case("proxy-authorization"))
            });
            test_http::response(
                200,
                "text/plain",
                if authenticated {
                    "unexpected header"
                } else {
                    "explicit proxy"
                },
            )
        });
        let origin = test_http::spawn_mock_server("OAuth mock origin", |_| {
            test_http::response(200, "text/plain", "origin")
        });
        let fallback = test_http::spawn_mock_server("OAuth fallback route", |_| {
            test_http::response(200, "text/plain", "fallback proxy")
        });
        let explicit_address = explicit.url.strip_prefix("http://").unwrap();
        let mut fallback_url = url::Url::parse(&fallback.url).unwrap();
        fallback_url.set_username("fixture-marker").unwrap();
        let routes = ProxyEnvironment::from_lookup(|name| match name {
            "http_proxy" => Some(explicit_address.into()),
            "ALL_PROXY" => Some(fallback_url.as_str().into()),
            _ => None,
        })
        .unwrap();
        let builder = reqwest::blocking::Client::builder().timeout(Duration::from_secs(2));
        let response = routes
            .apply_blocking(builder)
            .build()
            .unwrap()
            .get(&origin.url)
            .send()
            .unwrap();
        assert_eq!(response.text().unwrap(), "explicit proxy");
    }

    #[tokio::test]
    async fn http_proxy_sends_auth_only_for_the_selected_route() {
        use super::super::auth::test_http;

        let explicit = test_http::spawn_mock_server("explicit proxy", |request| {
            let authenticated = request.lines().any(|line| {
                line.split_once(':')
                    .is_some_and(|(name, _)| name.eq_ignore_ascii_case("proxy-authorization"))
            });
            test_http::response(
                200,
                "text/plain",
                if authenticated {
                    "unexpected header"
                } else {
                    "explicit proxy"
                },
            )
        });
        let origin = test_http::spawn_mock_server("origin", |_| {
            test_http::response(200, "text/plain", "origin")
        });
        let all_proxy = test_http::spawn_mock_server("fallback proxy", |_| {
            test_http::response(200, "text/plain", "fallback proxy")
        });
        let mut fallback_url = url::Url::parse(&all_proxy.url).unwrap();
        fallback_url.set_username("fixture-marker").unwrap();
        let routes = ProxyEnvironment {
            http_proxy: Some(explicit.url.clone()),
            https_proxy: None,
            all_proxy: Some(fallback_url.to_string()),
            no_proxy: None,
        };
        let builder = reqwest::Client::builder().timeout(Duration::from_secs(2));
        let response = routes
            .apply(builder)
            .build()
            .unwrap()
            .get(&origin.url)
            .send()
            .await
            .unwrap();
        assert_eq!(response.text().await.unwrap(), "explicit proxy");
    }

    async fn assert_http_proxy_connect_attempts(live: bool, refuse_auth: bool) {
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin_addr = origin.local_addr().unwrap();
        let routes = ProxyEnvironment {
            https_proxy: Some(format!("http://{}", proxy.local_addr().unwrap())),
            ..ProxyEnvironment::default()
        };
        let mut client = authenticated_http_test_client(format!("https://{origin_addr}/responses"));
        client.client = routes.apply(reqwest::Client::builder()).build().unwrap();
        client.header_timeout_ms = 1_000;
        let client = Arc::new(client);
        let connects = std::sync::atomic::AtomicUsize::new(0);
        let serve = async {
            loop {
                let (mut socket, _) = proxy.accept().await.unwrap();
                let request = read_http_request(&mut socket).await;
                assert!(request.starts_with(format!("CONNECT {origin_addr} ").as_bytes()));
                connects.fetch_add(1, Ordering::SeqCst);
                if refuse_auth {
                    socket.write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await.unwrap();
                }
                // The transient control closes the tunnel before the POST is sent.
                socket.shutdown().await.unwrap();
            }
        };
        let ctx = http_test_context();
        let body = buffered_test_request();
        let result = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::select! {
                () = serve => unreachable!(),
                _ = origin.accept() => panic!("a failed CONNECT must not fall back to a direct connection"),
                result = async {
                    if live {
                        client.stream_codex_http_events(&body, &ctx).await.map(|_| ())
                    } else {
                        client.post_codex_with_transport(&body, &ctx, None, crate::config::CodexTransport::Http).await.map(|_| ())
                    }
                } => result,
            }
        }).await.unwrap();
        let error = result.unwrap_err();
        assert_eq!(
            error.detail.as_deref(),
            refuse_auth.then_some(HTTP_PROXY_AUTH_REQUIRED_DETAIL)
        );
        assert_eq!(
            connects.load(Ordering::SeqCst),
            if refuse_auth {
                1
            } else {
                MAX_BUFFERED_TRANSPORT_ATTEMPTS as usize
            },
            "{error}"
        );
    }

    #[tokio::test]
    async fn buffered_http_proxy_connect_407_is_not_retried() {
        assert_http_proxy_connect_attempts(false, true).await;
    }

    #[tokio::test]
    async fn live_http_proxy_connect_407_is_not_retried() {
        assert_http_proxy_connect_attempts(true, true).await;
    }

    #[tokio::test]
    async fn http_proxy_connect_transient_failure_preserves_retry_budget() {
        assert_http_proxy_connect_attempts(false, false).await;
        assert_http_proxy_connect_attempts(true, false).await;
    }

    #[tokio::test]
    async fn http_proxy_wildcard_entry_bypasses_loopback_ip() {
        use super::super::auth::test_http;
        let proxy = test_http::spawn_mock_server("proxy", |_| {
            test_http::response(200, "text/plain", "proxy")
        });
        let origin = test_http::spawn_mock_server("origin", |_| {
            test_http::response(200, "text/plain", "origin")
        });
        let no_proxy = "example.invalid, *, other.invalid";
        let routes = ProxyEnvironment {
            http_proxy: None,
            https_proxy: None,
            all_proxy: Some(proxy.url.clone()),
            no_proxy: Some(no_proxy.into()),
        };
        let builder = reqwest::Client::builder().timeout(Duration::from_secs(2));
        let response = routes
            .apply(builder)
            .build()
            .unwrap()
            .get(&origin.url)
            .send()
            .await
            .unwrap();
        assert_eq!(response.text().await.unwrap(), "origin");
    }

    #[test]
    fn custom_client_auto_fallback_tracks_effective_proxy_route() {
        let proxy = "http://proxy.example:8080";
        let proxied =
            super::super::websocket::WebSocketProxyConfig::new(None, Some(proxy), None, None);
        assert!(!custom_client_auto_http_fallback_enabled(
            "https://codex.invalid/responses",
            &proxied
        ));

        let bypassed = super::super::websocket::WebSocketProxyConfig::new(
            None,
            Some(proxy),
            None,
            Some("codex.invalid"),
        );
        assert!(custom_client_auto_http_fallback_enabled(
            "https://codex.invalid/responses",
            &bypassed
        ));
    }

    fn http_test_auth() -> StoredAuth {
        StoredAuth {
            access: "test".into(),
            refresh: String::new(),
            account_id: Some("acct".into()),
            expires: u64::MAX,
        }
    }

    fn http_test_context() -> RequestContext {
        RequestContext {
            req_id: "http-body-test".into(),
            session_id: None,
            session_seq: None,
            provider: "codex".into(),
            traffic: None,
            monitor: None,
        }
    }

    fn http_test_client(base_url: String, body_idle_timeout_ms: u64) -> CodexHttpClient {
        CodexHttpClient::new_for_test(
            reqwest::Client::builder().no_proxy().build().unwrap(),
            base_url,
            100,
            body_idle_timeout_ms,
        )
    }

    fn buffered_test_request() -> ResponsesRequest {
        ResponsesRequest {
            model: "gpt-5.6-sol".into(),
            instructions: None,
            input: vec![],
            tools: None,
            tool_choice: None,
            store: false,
            stream: true,
            parallel_tool_calls: true,
            include: None,
            client_metadata: None,
            service_tier: None,
            prompt_cache_key: None,
            text: super::super::translate::request::ResponsesText {
                verbosity: None,
                format: None,
            },
            reasoning: None,
        }
    }

    fn buffered_request_with_texts(texts: &[&str]) -> ResponsesRequest {
        let mut request = buffered_test_request();
        request.input = texts
            .iter()
            .map(
                |text| super::super::translate::request::ResponsesInputItem::Message {
                    role: "user".to_string(),
                    content: vec![
                        super::super::translate::request::ResponsesContentPart::InputText {
                            text: (*text).to_string(),
                        },
                    ],
                },
            )
            .collect();
        request
    }

    #[derive(Clone, Copy)]
    enum ProfileChange {
        None,
        Login,
        Logout,
    }

    async fn cancel_live_ws_during_refresh(startup: bool, change: ProfileChange) {
        use super::super::auth::token_store::CodexTokenStore;
        use crate::auth::{KeychainFileAuthStore, SystemKeychain};
        use tokio::sync::oneshot;

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("auth.json").to_string_lossy().into_owned();
        let profile = || {
            CodexTokenStore::new(KeychainFileAuthStore::new(
                path.clone(),
                path.clone(),
                "synthetic-service",
                "synthetic-account",
                false,
                SystemKeychain,
            ))
        };
        let original = StoredAuth {
            access: "initial-access".into(),
            refresh: "initial-refresh".into(),
            expires: u64::MAX,
            account_id: None,
        };
        let replacement = StoredAuth {
            access: "new-login-access".into(),
            refresh: "new-login-refresh".into(),
            expires: u64::MAX,
            account_id: Some("new-account".into()),
        };
        profile().save_auth(original.clone()).unwrap();

        let listener = Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
        let upstream = listener.local_addr().unwrap();
        let upstream_listener = Arc::clone(&listener);
        let websocket_peer = tokio::spawn(async move {
            let (mut socket, _) = upstream_listener.accept().await.unwrap();
            if startup {
                let request = read_http_request(&mut socket).await;
                assert!(
                    String::from_utf8_lossy(&request)
                        .to_ascii_lowercase()
                        .contains("upgrade: websocket")
                );
                socket.write_all(b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await.unwrap();
            } else {
                let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                let request = next_websocket_json(&mut ws).await;
                assert_eq!(request["input"][0]["content"][0]["text"], "fixture history");
                ws.send(tokio_tungstenite::tungstenite::Message::Text(
                    r#"{"type":"error","status":401,"error":{"code":"authentication_error","message":"synthetic renewal required"}}"#.into(),
                )).await.unwrap();
                use futures_util::StreamExt;
                let next = ws.next().await;
                assert!(!matches!(
                    next,
                    Some(Ok(tokio_tungstenite::tungstenite::Message::Text(_)))
                ));
            }
        });
        let issuer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/oauth/token", issuer.local_addr().unwrap());
        let (sent, received) = oneshot::channel();
        let (resume, paused) = oneshot::channel();
        let issuer = tokio::spawn(async move {
            let (mut socket, _) = issuer.accept().await.unwrap();
            let request = read_http_request(&mut socket).await;
            assert!(String::from_utf8_lossy(&request).contains("refresh_token=initial-refresh"));
            sent.send(()).unwrap();
            paused.await.unwrap();
            let body = r#"{"access_token":"rotated-access","refresh_token":"rotated-refresh","expires_in":3600}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            // A dropped request may already have disconnected from the issuer.
            let _ = socket.write_all(response.as_bytes()).await;
        });

        let mut client = http_test_client(format!("http://{upstream}/responses"), 1_000);
        client.auth_manager = Arc::new(CodexAuthManager::with_test_issuer(profile(), endpoint));
        let manager = Arc::clone(&client.auth_manager);
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let (rx, publisher) = super::super::websocket::CodexWebSocketEventStream::pending(rx);
        let tx = publisher.sender(tx);
        let coordinator = tokio::spawn(async move {
            client
                .coordinate_live_websocket_events(
                    Arc::new(buffered_request_with_texts(&["fixture history"])),
                    http_test_context(),
                    None,
                    original,
                    tx,
                    publisher,
                    LiveWebSocketConsumer::Messages,
                    None,
                )
                .await;
        });
        tokio::time::timeout(Duration::from_secs(3), received)
            .await
            .unwrap()
            .unwrap();
        drop(rx);
        tokio::time::timeout(Duration::from_secs(2), coordinator)
            .await
            .expect("the WS coordinator must finish while refresh is paused")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), websocket_peer)
            .await
            .expect("the original transport must finish while refresh is paused")
            .unwrap();
        match change {
            ProfileChange::None => {}
            ProfileChange::Login => profile().save_auth(replacement.clone()).unwrap(),
            ProfileChange::Logout => profile().clear_auth().unwrap(),
        }
        resume.send(()).unwrap();
        issuer.await.unwrap();

        // Queue behind single-flight without issuing another refresh. Once this
        // completes, the original exchange must already have committed or lost CAS.
        let auth =
            tokio::time::timeout(Duration::from_secs(3), manager.force_refresh("not-current"))
                .await
                .unwrap();
        match change {
            ProfileChange::None => {
                let auth = auth.unwrap();
                assert_eq!(
                    auth.access, "rotated-access",
                    "dropped WS receiver must not discard the issuer result"
                );
                assert_eq!(auth.account_id, None);
                assert_eq!(profile().load_auth().unwrap(), Some(auth));
            }
            ProfileChange::Login => {
                assert_eq!(auth.unwrap(), replacement);
                assert_eq!(profile().load_auth().unwrap(), Some(replacement));
            }
            ProfileChange::Logout => {
                assert!(auth.is_err());
                assert_eq!(profile().load_auth().unwrap(), None);
            }
        }
        assert!(
            futures_util::FutureExt::now_or_never(listener.accept()).is_none(),
            "cancelled request must not open another upstream connection"
        );
    }

    async fn cancel_buffered_messages_during_refresh(expired: bool, change: ProfileChange) {
        use super::super::auth::token_store::CodexTokenStore;
        use crate::auth::{KeychainFileAuthStore, SystemKeychain};
        use tokio::sync::oneshot;

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("auth.json").to_string_lossy().into_owned();
        let profile = || {
            CodexTokenStore::new(KeychainFileAuthStore::new(
                path.clone(),
                path.clone(),
                "synthetic-service",
                "synthetic-account",
                false,
                SystemKeychain,
            ))
        };
        let original = StoredAuth {
            refresh: "synthetic-refresh".into(),
            expires: if expired { 0 } else { u64::MAX },
            ..http_test_auth()
        };
        let replacement = StoredAuth {
            access: "replacement-access".into(),
            account_id: Some("replacement-profile".into()),
            ..original.clone()
        };
        profile().save_auth(original).unwrap();
        let upstream = Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
        let peer = if expired {
            None
        } else {
            let upstream = Arc::clone(&upstream);
            Some(tokio::spawn(async move {
                let (mut socket, _) = upstream.accept().await.unwrap();
                read_http_request(&mut socket).await;
                socket.write_all(b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await.unwrap();
            }))
        };
        let issuer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/oauth/token", issuer.local_addr().unwrap());
        let (sent, received) = oneshot::channel();
        let (resume, paused) = oneshot::channel();
        let issuer = tokio::spawn(async move {
            let (mut socket, _) = issuer.accept().await.unwrap();
            let request = read_http_request(&mut socket).await;
            assert!(String::from_utf8_lossy(&request).contains("refresh_token=synthetic-refresh"));
            sent.send(()).unwrap();
            paused.await.unwrap();
            let body = r#"{"access_token":"rotated-access","refresh_token":"rotated-refresh","expires_in":3600}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len(),
            );
            let _ = socket.write_all(response.as_bytes()).await;
        });
        let mut client = http_test_client(
            format!("http://{}/responses", upstream.local_addr().unwrap()),
            1_000,
        );
        client.auth_manager = Arc::new(CodexAuthManager::with_test_issuer(profile(), endpoint));
        let manager = Arc::clone(&client.auth_manager);
        let client = Arc::new(client).for_messages(false);
        let request = tokio::spawn(async move {
            client
                .post_codex_with_transport(
                    &buffered_test_request(),
                    &http_test_context(),
                    None,
                    crate::config::CodexTransport::Http,
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), received)
            .await
            .unwrap()
            .unwrap();
        request.abort();
        assert!(request.await.err().is_some_and(|err| err.is_cancelled()));
        match change {
            ProfileChange::None => {}
            ProfileChange::Login => profile().save_auth(replacement.clone()).unwrap(),
            ProfileChange::Logout => profile().clear_auth().unwrap(),
        }
        resume.send(()).unwrap();
        issuer.await.unwrap();
        // Observe the completed single-flight without asking for another exchange.
        let _ = tokio::time::timeout(Duration::from_secs(3), manager.force_refresh("not-current"))
            .await
            .unwrap();
        let stored = profile().load_auth().unwrap();
        match change {
            ProfileChange::None => {
                let stored = stored.unwrap();
                assert_eq!(
                    stored.access, "rotated-access",
                    "cancelled buffered request lost the issuer rotation"
                );
                assert_eq!(stored.refresh, "rotated-refresh");
            }
            ProfileChange::Login => assert_eq!(stored, Some(replacement)),
            ProfileChange::Logout => assert_eq!(stored, None),
        }
        if let Some(peer) = peer {
            peer.await.unwrap();
        }
        assert!(
            futures_util::FutureExt::now_or_never(upstream.accept()).is_none(),
            "cancelled buffered request must not send a generation after refresh"
        );
    }

    #[tokio::test]
    async fn cancelled_buffered_messages_401_preserves_issued_refresh() {
        cancel_buffered_messages_during_refresh(false, ProfileChange::None).await;
    }

    #[tokio::test]
    async fn cancelled_buffered_messages_initial_auth_preserves_issued_refresh() {
        cancel_buffered_messages_during_refresh(true, ProfileChange::None).await;
    }

    #[tokio::test]
    async fn cancelled_buffered_messages_refresh_cannot_replace_newer_login_or_logout() {
        cancel_buffered_messages_during_refresh(false, ProfileChange::Login).await;
        cancel_buffered_messages_during_refresh(false, ProfileChange::Logout).await;
    }

    async fn cancel_live_http_during_refresh(change_login: bool) {
        use super::super::auth::token_store::CodexTokenStore;
        use crate::auth::{KeychainFileAuthStore, SystemKeychain};
        use tokio::sync::oneshot;

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("auth.json").to_string_lossy().into_owned();
        let profile = || {
            CodexTokenStore::new(KeychainFileAuthStore::new(
                path.clone(),
                path.clone(),
                "synthetic-service",
                "synthetic-account",
                false,
                SystemKeychain,
            ))
        };
        let original = StoredAuth {
            refresh: "synthetic-refresh".into(),
            ..http_test_auth()
        };
        let replacement = StoredAuth {
            account_id: Some("replacement-profile".into()),
            ..original.clone()
        };
        profile().save_auth(original.clone()).unwrap();
        let listener = Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
        let upstream = listener.local_addr().unwrap();
        let peer = {
            let listener = Arc::clone(&listener);
            tokio::spawn(async move {
                for response in [
                    &b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"[..],
                    &b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"[..],
                ] {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    read_http_request(&mut socket).await;
                    socket.write_all(response).await.unwrap();
                }
            })
        };
        let issuer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/oauth/token", issuer.local_addr().unwrap());
        let (started, issued) = oneshot::channel();
        let (resume, paused) = oneshot::channel();
        let issuer = tokio::spawn(async move {
            let (mut socket, _) = issuer.accept().await.unwrap();
            read_http_request(&mut socket).await;
            started.send(()).unwrap();
            paused.await.unwrap();
            let body = r#"{"access_token":"issuer-rotation","refresh_token":"new-refresh","expires_in":3600}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        });
        let mut client = http_test_client(format!("http://{upstream}/responses"), 1_000);
        client.auth_manager = Arc::new(CodexAuthManager::with_test_issuer(profile(), endpoint));
        let manager = Arc::clone(&client.auth_manager);
        let client = Arc::new(client);
        let (finished, reader_done) = oneshot::channel();
        let events = HTTP_READER_COMPLETION
            .scope(
                std::cell::Cell::new(Some(finished)),
                client.stream_codex_http_events(&buffered_test_request(), &http_test_context()),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), issued)
            .await
            .unwrap()
            .unwrap();
        let reader = Arc::downgrade(&client);
        drop(client);
        drop(events);
        tokio::time::timeout(Duration::from_secs(2), reader_done)
            .await
            .expect("the reader must finish while refresh is paused")
            .unwrap();
        assert!(
            reader.upgrade().is_none(),
            "the reader must finish while refresh is paused"
        );
        if change_login {
            profile().save_auth(replacement.clone()).unwrap();
        }
        resume.send(()).unwrap();
        issuer.await.unwrap();
        // Wait behind the existing single-flight, without issuing a new exchange.
        let stored =
            tokio::time::timeout(Duration::from_secs(3), manager.force_refresh("not-current"))
                .await
                .unwrap()
                .unwrap();
        if change_login {
            assert!(
                stored == replacement,
                "late refresh must preserve the newer login"
            );
        } else {
            assert!(
                stored.access == "issuer-rotation",
                "dropped HTTP receiver must not discard the issuer result"
            );
        }
        assert!(profile().load_auth().unwrap() == Some(stored));
        peer.await.unwrap();
        assert!(
            futures_util::FutureExt::now_or_never(listener.accept()).is_none(),
            "cancelled HTTP request must not retry upstream"
        );
    }

    #[tokio::test]
    async fn cancelled_http_receiver_preserves_issued_refresh() {
        cancel_live_http_during_refresh(false).await;
    }

    #[tokio::test]
    async fn cancelled_http_refresh_does_not_replace_new_login() {
        cancel_live_http_during_refresh(true).await;
    }

    #[tokio::test]
    async fn cancelled_ws_startup_preserves_issued_refresh() {
        cancel_live_ws_during_refresh(true, ProfileChange::None).await;
    }

    #[tokio::test]
    async fn cancelled_ws_turn_preserves_issued_refresh() {
        cancel_live_ws_during_refresh(false, ProfileChange::None).await;
    }

    #[tokio::test]
    async fn cancelled_ws_refresh_does_not_replace_login_or_restore_logout() {
        cancel_live_ws_during_refresh(true, ProfileChange::Login).await;
        cancel_live_ws_during_refresh(false, ProfileChange::Logout).await;
    }

    #[tokio::test]
    async fn stream_handoffs_share_full_history_and_release_it_on_cancellation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (payload_tx, payload_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            payload_tx
                .send(next_websocket_json(&mut websocket).await)
                .unwrap();
            release_rx.await.unwrap();
        });
        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )));
        let request = Arc::new(buffered_request_with_texts(&["original", "last"]));
        let weak = Arc::downgrade(&request);
        let events = client
            .stream_codex_websocket_events_shared_for_owner(
                Arc::clone(&request),
                &http_test_context(),
                None,
            )
            .await
            .unwrap();
        let payload = payload_rx.await.unwrap();
        assert_eq!(payload["input"][0]["content"][0]["text"], "original");
        assert_eq!(payload["input"][1]["content"][0]["text"], "last");
        assert_eq!(
            Arc::strong_count(&request),
            2,
            "reader retains the same immutable history allocation"
        );
        drop(request);
        assert!(weak.upgrade().is_some());
        drop(events);
        tokio::time::timeout(Duration::from_secs(1), async {
            while weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled reader releases request history");
        release_tx.send(()).unwrap();
        server.await.unwrap();
    }

    async fn next_websocket_json(
        websocket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    ) -> serde_json::Value {
        loop {
            match websocket.next().await {
                Some(Ok(tokio_tungstenite::tungstenite::Message::Ping(payload))) => {
                    websocket
                        .send(tokio_tungstenite::tungstenite::Message::Pong(payload))
                        .await
                        .unwrap();
                }
                Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text))) => {
                    return serde_json::from_str(&text).unwrap();
                }
                other => panic!("unexpected WebSocket request frame: {other:?}"),
            }
        }
    }

    async fn send_completed_websocket_response(
        websocket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
        response_id: &str,
    ) {
        websocket
            .send(tokio_tungstenite::tungstenite::Message::Text(
                serde_json::json!({
                    "type": "response.completed",
                    "response": {
                        "id": response_id,
                        "status": "completed",
                        "output": []
                    }
                })
                .to_string(),
            ))
            .await
            .unwrap();
    }

    async fn send_nested_previous_response_missing(
        websocket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    ) {
        websocket
            .send(tokio_tungstenite::tungstenite::Message::Text(
                serde_json::json!({
                    "type": "response.failed",
                    "response": {
                        "status": "failed",
                        "error": {
                            "code": "previous_response_not_found",
                            "message": "Previous response not found"
                        }
                    }
                })
                .to_string(),
            ))
            .await
            .unwrap();
    }

    fn authenticated_http_test_client(base_url: String) -> CodexHttpClient {
        let client = http_test_client(base_url, 100);
        client.auth_manager().set_test_auth(http_test_auth());
        client
    }

    #[tokio::test]
    async fn compact_response_idle_budget_is_request_local() {
        let base = Arc::new(http_test_client("http://localhost".into(), 300_000));
        let compact = base.for_messages(true);
        let ordinary = base.for_messages(false);
        assert_eq!(compact.body_idle_timeout_ms(), 1_200_000);
        assert_eq!(ordinary.body_idle_timeout_ms(), 420_000);
        assert_eq!(compact.header_timeout_ms, ordinary.header_timeout_ms);
        assert_eq!(base.body_idle_timeout_ms(), 300_000);
        assert!(Arc::ptr_eq(&compact.auth_manager, &ordinary.auth_manager));
        assert!(Arc::ptr_eq(
            &compact.websocket_proxy_config,
            &ordinary.websocket_proxy_config
        ));
    }

    #[tokio::test]
    async fn compact_websocket_idle_budget_applies_after_response_created() {
        for (compact, expected_ms) in [(true, 1_200_000_u64), (false, 420_000)] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (done, hold) = tokio::sync::oneshot::channel();
            let peer = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                next_websocket_json(&mut ws).await;
                ws.send(tokio_tungstenite::tungstenite::Message::Text(
                    r#"{"type":"response.created"}"#.into(),
                ))
                .await
                .unwrap();
                hold.await.unwrap();
            });
            let client = Arc::new(authenticated_http_test_client(format!(
                "http://{addr}/responses"
            )));
            let mut events = client
                .for_messages(compact)
                .stream_codex_websocket_events(&buffered_test_request(), &http_test_context(), None)
                .await
                .unwrap();
            assert_eq!(
                events.recv().await.unwrap().unwrap()["type"],
                "response.created"
            );
            // Pause only after the real socket handshake and the first upstream event.
            tokio::time::pause();
            let err = events.recv().await.unwrap().unwrap_err();
            tokio::time::resume();
            assert_eq!(
                err.message,
                format!("WebSocket idle timeout after {expected_ms}ms")
            );
            done.send(()).unwrap();
            peer.await.unwrap();
        }
    }

    async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
        let mut request = Vec::new();
        let mut chunk = [0_u8; 4096];
        loop {
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0, "request ended before its body was complete");
            request.extend_from_slice(&chunk[..read]);
            let Some(header_end) = request.windows(4).position(|part| part == b"\r\n\r\n") else {
                continue;
            };
            let headers = String::from_utf8_lossy(&request[..header_end]);
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            if request.len() >= header_end + 4 + content_length {
                return request;
            }
        }
    }

    #[tokio::test]
    async fn image_request_refreshes_once_after_unauthorized() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )));
        let server_client = client.clone();
        let server = tokio::spawn(async move {
            for attempt in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = read_http_request(&mut stream).await;
                let request = String::from_utf8_lossy(&request);
                if attempt == 0 {
                    assert!(request.contains("authorization: Bearer test"));
                    server_client.auth_manager().set_test_auth(StoredAuth {
                        access: "rotated".into(),
                        refresh: "rotated-refresh".into(),
                        account_id: Some("acct".into()),
                        expires: u64::MAX,
                    });
                    stream
                        .write_all(
                            b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                } else {
                    assert!(request.contains("authorization: Bearer rotated"));
                    assert!(request.contains("chatgpt-account-id: acct"));
                    stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}",
                        )
                        .await
                        .unwrap();
                }
            }
        });

        let response = client
            .post_image_json(
                &format!("http://{addr}"),
                super::super::images::ImageOperation::Generation,
                &serde_json::json!({"model":"gpt-image-2","prompt":"draw"}),
                &http_test_context(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        server.await.unwrap();
    }

    async fn image_request_with_replaced_login(
        initial_account: Option<&str>,
        new_account: Option<&str>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = authenticated_http_test_client(format!("http://{addr}/responses"));
        client.auth_manager().set_test_auth(StoredAuth {
            access: "initial-access".into(),
            refresh: "initial-refresh".into(),
            account_id: initial_account.map(str::to_owned),
            expires: u64::MAX,
        });
        let server_client = client.clone();
        let new_account = new_account.map(str::to_owned);
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut stream).await;
            assert!(
                String::from_utf8_lossy(&request).contains("authorization: Bearer initial-access")
            );
            server_client.auth_manager().set_test_auth(StoredAuth {
                access: "new-login-access".into(),
                refresh: "new-login-refresh".into(),
                account_id: new_account,
                expires: u64::MAX,
            });
            stream
                .write_all(
                    b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            let (mut unexpected_request, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut unexpected_request).await;
            unexpected_request.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}").await.unwrap();
        });

        let result = tokio::time::timeout(
            Duration::from_secs(3),
            client.post_image_json(
                &format!("http://{addr}"),
                super::super::images::ImageOperation::Generation,
                &serde_json::json!({"model":"gpt-image-2","prompt":"draw"}),
                &http_test_context(),
            ),
        )
        .await
        .expect("request must finish");
        server.abort();
        let error = result.expect_err("a replaced login must not authorize the original request");
        assert_eq!(error.status, 401);
    }

    #[tokio::test]
    async fn image_request_does_not_retry_with_another_account() {
        image_request_with_replaced_login(Some("first-account"), Some("second-account")).await;
    }

    #[tokio::test]
    async fn image_request_does_not_retry_with_a_different_unidentified_login() {
        image_request_with_replaced_login(None, None).await;
    }

    #[tokio::test]
    async fn image_request_does_not_retry_server_errors() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _request = read_http_request(&mut stream).await;
            stream
                .write_all(
                    b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(50), listener.accept())
                    .await
                    .is_err()
            );
        });

        let client = authenticated_http_test_client(format!("http://{addr}/responses"));
        let response = client
            .post_image_json(
                &format!("http://{addr}"),
                super::super::images::ImageOperation::Generation,
                &serde_json::json!({"model":"gpt-image-2","prompt":"draw"}),
                &http_test_context(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn image_request_uses_fixed_path_oauth_and_json_body() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut stream).await;
            let header_end = request
                .windows(4)
                .position(|part| part == b"\r\n\r\n")
                .unwrap();
            let headers = String::from_utf8_lossy(&request[..header_end]);
            assert!(headers.starts_with("POST /root/images/generations HTTP/1.1"));
            assert!(headers.contains("authorization: Bearer test"));
            assert!(headers.contains("chatgpt-account-id: acct"));
            let body: serde_json::Value =
                serde_json::from_slice(&request[header_end + 4..]).unwrap();
            assert_eq!(body["model"], "gpt-image-2");
            assert_eq!(body["prompt"], "draw a fox");
            let response = br#"{"created":1,"data":[{"b64_json":"aW1n"}]}"#;
            let head = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                response.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(response).await.unwrap();
        });

        let client = authenticated_http_test_client(format!("http://{addr}/responses"));
        let response = client
            .post_image_json(
                &format!("http://{addr}/root"),
                super::super::images::ImageOperation::Generation,
                &serde_json::json!({"model":"gpt-image-2","prompt":"draw a fox"}),
                &http_test_context(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        server.await.unwrap();
    }

    async fn write_http_chunk(stream: &mut tokio::net::TcpStream, body: &[u8]) {
        stream
            .write_all(format!("{:x}\r\n", body.len()).as_bytes())
            .await
            .unwrap();
        stream.write_all(body).await.unwrap();
        stream.write_all(b"\r\n").await.unwrap();
        stream.flush().await.unwrap();
    }

    #[test]
    fn http_sse_decoder_handles_fragmented_crlf_and_done_marker() {
        let mut decoder = HttpSseDecoder::default();
        assert!(
            decoder
                .push(b"event: response.output_text.delta\r")
                .unwrap()
                .is_empty()
        );
        let events = decoder
            .push(b"\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\r\n\r\n")
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].event.as_deref(),
            Some("response.output_text.delta")
        );
        assert_eq!(
            events[0]
                .payload
                .as_ref()
                .and_then(|payload| payload.get("delta"))
                .and_then(|value| value.as_str()),
            Some("ok")
        );

        let done = decoder.push(b"data: [DONE]\n\n").unwrap();
        assert_eq!(done.len(), 1);
        assert!(done[0].payload.is_none());
        decoder.finish().unwrap();
    }

    #[test]
    fn http_sse_blank_data_is_ignored_only_by_buffered_messages_observer() {
        let blank = b"data:  \t\r\n\r\n";
        let corrupt = b"data: not-json\n\n";
        assert!(HttpSseDecoder::default().push(blank).is_err());
        assert!(HttpSseDecoder::for_buffered_body().push(blank).is_err());

        let mut observer = HttpQuotaObserver::for_buffered_messages();
        let mut seen = Vec::new();
        observer.observe_with(blank, |_| panic!("blank data is not an event"));
        observer.observe_with(b"data: {\"type\":\"ping\"}\n\n", |event| {
            seen.push(event.clone())
        });
        assert_eq!(seen, [serde_json::json!({"type":"ping"})]);
        observer.observe_with(corrupt, |_| panic!("corrupt data is not an event"));
        assert!(observer.0.is_none(), "corrupt JSON still stops observation");
    }

    #[test]
    fn http_sse_size_limit_is_not_retryable() {
        assert!(!retryable_http_stream_error(&http_sse_error(
            "Codex SSE frame exceeds the size limit",
        )));
        assert!(retryable_http_stream_error(&http_sse_error(
            "Codex SSE frame contains invalid JSON",
        )));
        assert!(retryable_http_stream_error(&http_sse_error(
            "Codex SSE frame contains invalid UTF-8",
        )));
    }

    #[tokio::test]
    async fn http_structural_overflow_is_explicit_and_never_retried() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut stream).await;
            let mut body = String::new();
            for index in 0..1025 {
                body.push_str(&format!("data: {{\"type\":\"response.output_item.added\",\"output_index\":{index},\"item\":{{\"type\":\"message\"}}}}\n\n"));
            }
            body.push_str("data: {\"type\":\"response.completed\",\"response\":{}}\n\n");
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(100), listener.accept())
                    .await
                    .is_err()
            );
        });
        let client = authenticated_http_test_client(format!("http://{addr}/responses"));
        let mut events = Arc::new(client)
            .stream_codex_http_events(&buffered_test_request(), &http_test_context())
            .await
            .unwrap();
        let mut failure = None;
        while let Some(event) = events.recv().await {
            match event {
                Err(error) => {
                    failure = Some(error);
                    break;
                }
                Ok(value) => assert_ne!(
                    value["type"], "response.completed",
                    "overflow fabricated success"
                ),
            }
        }
        let error = failure.expect("bounded structural staging must fail explicitly");
        assert_eq!(error.detail.as_deref(), Some("codex_presemantic_limit"));
        assert!(!retryable_http_stream_error(&error));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn http_stream_forwards_event_before_terminal_body() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (text_tx, text_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let initial_records = super::super::rate_limits::TEST_RECORD_CALLS.get();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 16 * 1024];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            write_http_chunk(
                &mut stream,
                b"data: {\"type\":\"codex.rate_limits\",\"rate_limits\":{\"primary\":{\"used_percent\":17}}}\n\n",
            )
            .await;
            text_rx.await.unwrap();
            write_http_chunk(
                &mut stream,
                b"data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"hello\"}\n\n",
            )
            .await;
            release_rx.await.unwrap();
            write_http_chunk(
                &mut stream,
                b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"usage\":{}}}\n\n",
            )
            .await;
            stream.write_all(b"0\r\n\r\n").await.unwrap();
        });

        let client = Arc::new(http_test_client(format!("http://{addr}/responses"), 1_000));
        client.auth_manager().set_test_auth(http_test_auth());
        let mut events = client
            .stream_codex_http_events(&buffered_test_request(), &http_test_context())
            .await
            .unwrap();

        let synthetic = events.recv().await.unwrap().unwrap();
        assert_eq!(
            synthetic.get("type").and_then(|value| value.as_str()),
            Some("keepalive")
        );
        let quota = tokio::time::timeout(Duration::from_millis(200), events.recv())
            .await
            .expect("raw quota control must arrive before semantic output")
            .unwrap()
            .unwrap();
        assert_eq!(
            quota,
            serde_json::json!({"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":17}}})
        );
        assert_eq!(
            super::super::rate_limits::TEST_RECORD_CALLS.get(),
            initial_records + 1
        );
        text_tx.send(()).unwrap();
        let first_upstream = tokio::time::timeout(Duration::from_millis(200), events.recv())
            .await
            .expect("first upstream event must arrive before the response completes")
            .unwrap()
            .unwrap();
        assert_eq!(
            first_upstream.get("type").and_then(|value| value.as_str()),
            Some("response.output_text.delta")
        );

        release_tx.send(()).unwrap();
        let terminal = events.recv().await.unwrap().unwrap();
        assert_eq!(
            terminal.get("type").and_then(|value| value.as_str()),
            Some("response.completed")
        );
        server.await.unwrap();
        assert_eq!(
            super::super::rate_limits::TEST_RECORD_CALLS.get(),
            initial_records + 1
        );
    }

    #[tokio::test]
    async fn http_messages_stages_only_the_latest_normalized_quota() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (release, wait) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            read_http_request(&mut socket).await;
            socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n").await.unwrap();
            write_http_chunk(&mut socket, concat!(
                "data: {\"type\":\"codex.rate_limits\",\"rate_limits\":{\"primary\":{\"used_percent\":11}}}\n\n",
                "data: {\"type\":\"codex.rate_limits\",\"plan_type\":\"pro\",\"rate_limits\":{\"primary\":{\"used_percent\":23,\"reset_after_seconds\":60}},\"credits\":{\"has_credits\":true}}\n\n",
                "data: {\"type\":\"codex.rate_limits\",\"rate_limits\":{\"primary\":{\"used_percent\":\"unknown\"}}}\n\n",
            ).as_bytes()).await;
            wait.await.unwrap();
            write_http_chunk(&mut socket, b"data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n").await;
            socket.write_all(b"0\r\n\r\n").await.unwrap();
        });
        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )));
        let mut events = client
            .stream_codex_http_events_for_owner(&buffered_test_request(), &http_test_context())
            .await
            .unwrap();
        let mut recv = async || {
            tokio::time::timeout(Duration::from_secs(2), events.recv())
                .await
                .unwrap()
        };
        assert_eq!(recv().await.unwrap().unwrap()["type"], "keepalive");
        release.send(()).unwrap();
        let quota = recv().await.unwrap().unwrap();
        assert_eq!(
            quota,
            serde_json::json!({"type":"codex.rate_limits","plan_type":"pro","rate_limits":{"primary":{"used_percent":23.0}}})
        );
        assert_eq!(recv().await.unwrap().unwrap()["type"], "response.completed");
        assert!(recv().await.is_none());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn http_messages_idle_body_retry_requires_observed_precommit() {
        let mut unexpected = Vec::new();
        for (live, raw, unfinished) in [
            (true, false, true),
            (false, false, true),
            (true, false, false),
            (false, false, false),
            (true, true, true),
            (false, true, true),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let client = Arc::new(authenticated_http_test_client(format!(
                "http://{addr}/responses"
            )));
            let (replayed_tx, mut replayed_rx) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                let (mut first, _) = listener.accept().await.unwrap();
                assert!(read_http_request(&mut first).await.starts_with(b"POST "));
                first.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n").await.unwrap();
                let first_frame = if unfinished {
                    b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"unfinished\"}}\n".as_slice()
                } else {
                    b"data: {\"type\":\"response.in_progress\"}\n\n"
                };
                write_http_chunk(&mut first, first_frame).await;
                // Keep the first body open while waiting for a possible retry.
                let (mut second, _) = listener.accept().await.unwrap();
                assert!(read_http_request(&mut second).await.starts_with(b"POST "));
                replayed_tx.send(()).unwrap();
                let completion = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"replayed\"}}\n\n";
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{completion}",
                    completion.len()
                );
                second.write_all(response.as_bytes()).await.unwrap();
                drop(first);
            });
            let result = tokio::time::timeout(Duration::from_secs(5), async {
                let request = buffered_test_request();
                let ctx = http_test_context();
                if live {
                    let mut events = client
                        .stream_codex_http_events_with_refresh_budget(&request, &ctx, false, !raw)
                        .await
                        .unwrap();
                    while let Some(event) = events.recv().await {
                        let payload = event?;
                        if super::super::events::event_is_terminal(&payload) {
                            assert_eq!(payload["response"]["id"], "replayed");
                            return Ok(());
                        }
                    }
                    panic!("expected a terminal event or body error");
                }
                let response = client
                    .post_codex_with_transport_for_consumer(
                        &request,
                        &ctx,
                        None,
                        crate::config::CodexTransport::Http,
                        !raw,
                    )
                    .await?;
                assert!(String::from_utf8_lossy(&response.body).contains("replayed"));
                Ok::<_, CodexError>(())
            })
            .await
            .unwrap();
            server.abort();
            let replayed = replayed_rx.try_recv().is_ok();
            let wants_retry = raw || !unfinished;
            if replayed != wants_retry
                || result.is_ok() != wants_retry
                || result.as_ref().is_err_and(|error| {
                    !error.origin.is_protocol_rejection()
                        || !error
                            .message
                            .contains("for the next Codex response body chunk")
                })
            {
                unexpected.push((live, raw, unfinished, replayed, result));
            }
        }
        assert!(unexpected.is_empty(), "unexpected outcomes: {unexpected:?}");
    }

    #[tokio::test]
    async fn http_live_terminal_waits_for_eof_and_rejects_all_trailing_data() {
        for case in [
            "clean",
            "duplicate",
            "late_text",
            "malformed",
            "truncated",
            "coalesced_malformed",
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (sent_tx, sent_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                read_http_request(&mut socket).await;
                socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n").await.unwrap();
                let prefix = [
                    serde_json::json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"m","role":"assistant","content":[]}}),
                    serde_json::json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"answer"}),
                    serde_json::json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"m","content":[{"type":"output_text","text":"answer"}]}}),
                ].iter().map(|event| format!("data: {event}\n\n")).collect::<String>();
                write_http_chunk(&mut socket, prefix.as_bytes()).await;
                let terminal = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"status\":\"completed\",\"usage\":{}}}\n\n";
                let terminal = if case == "coalesced_malformed" {
                    format!("{terminal}data: not-json\n\n")
                } else {
                    terminal.to_string()
                };
                write_http_chunk(&mut socket, terminal.as_bytes()).await;
                sent_tx.send(()).unwrap();
                release_rx.await.unwrap();
                let tail = match case {
                    "duplicate" => {
                        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
                    }
                    "late_text" => {
                        "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"late\"}\n\n"
                    }
                    "malformed" => "data: not-json\n\n",
                    _ => "",
                };
                if !tail.is_empty() {
                    write_http_chunk(&mut socket, tail.as_bytes()).await;
                }
                if case != "truncated" {
                    let _ = socket.write_all(b"0\r\n\r\n").await;
                }
            });
            let client = Arc::new(http_test_client(
                format!("http://{address}/responses"),
                5_000,
            ));
            client.auth_manager().set_test_auth(http_test_auth());
            let mut events = client
                .stream_codex_http_events_for_owner(&buffered_test_request(), &http_test_context())
                .await
                .unwrap();
            let mut translator =
                crate::providers::codex::translate::live_stream::LiveStreamTranslator::new(
                    "m", "model",
                );
            let mut wire = Vec::new();
            for _ in 0..4 {
                let payload = tokio::time::timeout(Duration::from_secs(5), events.recv())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert!(!super::super::events::event_is_terminal(&payload), "{case}");
                wire.extend(translator.accept(&payload, None).unwrap());
            }
            sent_rx.await.unwrap();
            if case != "coalesced_malformed" {
                assert!(
                    tokio::time::timeout(Duration::from_millis(30), events.recv())
                        .await
                        .is_err(),
                    "terminal escaped before body EOF: {case}"
                );
            }
            release_tx.send(()).unwrap();
            let mut failure = None;
            while let Some(event) = tokio::time::timeout(Duration::from_secs(5), events.recv())
                .await
                .unwrap()
            {
                match event {
                    Ok(payload) => wire.extend(translator.accept(&payload, None).unwrap()),
                    Err(error) => {
                        wire.extend(translator.error_chunk(&error.message, "api_error", None));
                        failure = Some(error);
                        break;
                    }
                }
            }
            let wire = String::from_utf8(wire).unwrap();
            assert!(wire.contains("answer"), "{case}");
            assert_eq!(wire.contains("message_stop"), case == "clean", "{case}");
            assert_eq!(failure.is_some(), case != "clean", "{case}");
            assert!(
                !events.had_intervening_failure(),
                "committed text must not be replayed: {case}"
            );
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn http_stream_header_only_usage_limit_uses_response_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            read_http_request(&mut stream).await;
            let body = br#"data: {"type":"error","status_code":429,"error":{"type":"usage_limit_reached","message":"weekly \"limit\" reached","resets_in_seconds":90}}

"#;
            let head = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nx-codex-secondary-reset-after-seconds: 90\r\nx-codex-secondary-reset-at: 1789466238\r\nx-codex-secondary-window-minutes: 10080\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
        });

        let client = Arc::new(http_test_client(format!("http://{addr}/responses"), 1_000));
        client.auth_manager().set_test_auth(http_test_auth());
        let mut events = client
            .stream_codex_http_events(&buffered_test_request(), &http_test_context())
            .await
            .unwrap();

        assert_eq!(
            events.recv().await.unwrap().unwrap().get("type"),
            Some(&serde_json::json!("keepalive"))
        );
        let error = events.recv().await.unwrap().unwrap_err();
        assert_eq!(error.status, 429);
        let limit = error.usage_limit.expect("usage limit");
        assert_eq!(limit.message, "weekly \"limit\" reached");
        assert_eq!(limit.resets_at, Some(1789466238));
        assert_eq!(limit.window, Some(CodexLimitWindow::SevenDay));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn http_stream_retries_with_current_attempt_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for attempt in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                read_http_request(&mut stream).await;
                let (body, headers) = if attempt == 0 {
                    (
                        br#"data: {"type":"response.failed","status_code":503,"error":{"message":"server error","retry_after":"0"}}

"#.as_slice(),
                        "",
                    )
                } else {
                    (
                        br#"data: {"type":"error","status_code":429,"error":{"type":"usage_limit_reached","message":"weekly limit reached","resets_in_seconds":90}}

"#.as_slice(),
                        "x-codex-secondary-reset-after-seconds: 90\r\nx-codex-secondary-reset-at: 1789466238\r\nx-codex-secondary-window-minutes: 10080\r\n",
                    )
                };
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(head.as_bytes()).await.unwrap();
                stream.write_all(body).await.unwrap();
            }
        });

        let client = Arc::new(http_test_client(format!("http://{addr}/responses"), 1_000));
        client.auth_manager().set_test_auth(http_test_auth());
        let mut events = client
            .stream_codex_http_events(&buffered_test_request(), &http_test_context())
            .await
            .unwrap();
        let _ = events.recv().await.unwrap().unwrap();
        let error = events.recv().await.unwrap().unwrap_err();
        let limit = error.usage_limit.expect("usage limit");
        assert_eq!(limit.resets_at, Some(1789466238));
        assert_eq!(limit.window, Some(CodexLimitWindow::SevenDay));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn http_stream_does_not_resend_after_a_header_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut attempts = 0_u32;
            // Hold every accepted connection open. Closing one would look like
            // a transport failure and mask the header timeout under test.
            let mut held = Vec::new();
            while let Ok(Ok((mut stream, _))) =
                tokio::time::timeout(Duration::from_millis(400), listener.accept()).await
            {
                let mut request = [0_u8; 16 * 1024];
                assert!(stream.read(&mut request).await.unwrap() > 0);
                attempts += 1;
                held.push(stream);
            }
            attempts
        });

        let client = Arc::new(http_test_client(format!("http://{addr}/responses"), 1_000));
        client.auth_manager().set_test_auth(http_test_auth());
        let started_at = Instant::now();
        let error = match client
            .stream_codex_http_events(&buffered_test_request(), &http_test_context())
            .await
        {
            Ok(_) => panic!("a silent upstream must fail the request"),
            Err(error) => error,
        };
        let elapsed = started_at.elapsed();

        assert_eq!(error.status, 0);
        assert!(
            error
                .message
                .contains("Timed out waiting 100ms for Codex response headers"),
            "{}",
            error.message
        );
        assert_eq!(
            error.detail.as_deref(),
            Some(HTTP_RESPONSE_HEADERS_DETAIL),
            "the header timeout must stay distinguishable from a transport failure"
        );
        assert!(
            elapsed < Duration::from_millis(crate::retry::RETRY_INITIAL_DELAY_MS),
            "the header timeout must fail before the first retry backoff, took {elapsed:?}"
        );
        assert_eq!(
            server.await.unwrap(),
            1,
            "a header timeout must not re-send the request"
        );
    }

    #[tokio::test]
    async fn http_stream_bounds_initial_status_retries() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut attempts = 0_u32;
            while let Ok(Ok((mut stream, _))) =
                tokio::time::timeout(Duration::from_millis(100), listener.accept()).await
            {
                let mut request = [0_u8; 16 * 1024];
                assert!(stream.read(&mut request).await.unwrap() > 0);
                attempts += 1;
                stream
                    .write_all(
                        b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nretry-after: 0\r\nconnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
            }
            attempts
        });

        let client = Arc::new(http_test_client(format!("http://{addr}/responses"), 1_000));
        client.auth_manager().set_test_auth(http_test_auth());
        let error = match client
            .stream_codex_http_events(&buffered_test_request(), &http_test_context())
            .await
        {
            Ok(_) => panic!("retryable status must exhaust with an error"),
            Err(error) => error,
        };

        assert_eq!(error.status, 503);
        assert_eq!(
            server.await.unwrap(),
            MAX_BUFFERED_TRANSPORT_ATTEMPTS,
            "initial status failures must share the HTTP stream retry budget"
        );
    }

    #[tokio::test]
    async fn native_responses_replaces_auth_and_preserves_json_body() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 16 * 1024];
            let read = stream.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..read]);
            assert!(request.contains("authorization: Bearer test"));
            assert!(request.contains("chatgpt-account-id: acct"));
            assert!(request.contains("accept: application/json"));
            assert!(request.contains(r#""extra":{"kept":true}"#));
            let body = br#"{"id":"resp_native","object":"response"}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
        });

        let client = authenticated_http_test_client(format!("http://{addr}/v1/responses"));
        let response = client
            .post_native_responses(
                &serde_json::json!({
                    "model": "gpt-5.4",
                    "input": "hello",
                    "stream": false,
                    "extra": {"kept": true}
                }),
                &http_test_context(),
                false,
                false,
            )
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        assert_eq!(
            response.bytes().await.unwrap(),
            br#"{"id":"resp_native","object":"response"}"#.as_slice()
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn native_responses_refreshes_once_before_returning_body() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/v1/responses"
        )));
        let server_client = client.clone();
        let server = tokio::spawn(async move {
            for attempt in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 16 * 1024];
                let read = stream.read(&mut request).await.unwrap();
                let request = String::from_utf8_lossy(&request[..read]);
                if attempt == 0 {
                    assert!(request.contains("authorization: Bearer test"));
                    server_client.auth_manager().set_test_auth(StoredAuth {
                        access: "rotated".into(),
                        refresh: "rotated-refresh".into(),
                        account_id: Some("acct".into()),
                        expires: u64::MAX,
                    });
                    stream
                        .write_all(
                            b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                } else {
                    assert!(request.contains("authorization: Bearer rotated"));
                    assert!(request.contains("chatgpt-account-id: acct"));
                    stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}",
                        )
                        .await
                        .unwrap();
                }
            }
        });

        let response = client
            .post_native_responses(
                &serde_json::json!({"model":"gpt-5.4","input":"hello"}),
                &http_test_context(),
                false,
                false,
            )
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        assert_eq!(response.bytes().await.unwrap(), b"{}".as_slice());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn native_responses_does_not_follow_redirects() {
        let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source_addr = source.local_addr().unwrap();
        let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_addr = target.local_addr().unwrap();
        let source_server = tokio::spawn(async move {
            let (mut stream, _) = source.accept().await.unwrap();
            let mut request = [0_u8; 4096];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            let response = format!(
                "HTTP/1.1 302 Found\r\nlocation: http://{target_addr}/stolen\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });

        let client = authenticated_http_test_client(format!("http://{source_addr}/v1/responses"));
        let response = client
            .post_native_responses(
                &serde_json::json!({"model":"gpt-5.4","input":"hello"}),
                &http_test_context(),
                false,
                false,
            )
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::FOUND);
        source_server.await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), target.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn buffered_missing_origin_retries_full_context_and_rebinds_exact_socket() {
        let _registry_guard =
            super::super::continuation::lock_continuation_registry_for_async_tests().await;
        let _pool_guard = super::super::websocket::lock_codex_websocket_pool_for_tests().await;
        let owner = ContinuationOwner::Agent(
            "buffered-recovery-session".to_string(),
            "buffered-recovery-agent".to_string(),
        );
        super::super::continuation::clear_continuation_for_owner(Some(&owner));
        super::super::websocket::invalidate_pool_for_owner(&owner);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (request_tx, mut request_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let (first_socket, _) = listener.accept().await.unwrap();
            let mut first_websocket = tokio_tungstenite::accept_async(first_socket).await.unwrap();
            request_tx
                .send(next_websocket_json(&mut first_websocket).await)
                .unwrap();
            send_completed_websocket_response(&mut first_websocket, "resp_a").await;
            drop(first_websocket);

            let (second_socket, _) = listener.accept().await.unwrap();
            let mut second_websocket = tokio_tungstenite::accept_async(second_socket)
                .await
                .unwrap();
            request_tx
                .send(next_websocket_json(&mut second_websocket).await)
                .unwrap();
            send_completed_websocket_response(&mut second_websocket, "resp_b").await;
            request_tx
                .send(next_websocket_json(&mut second_websocket).await)
                .unwrap();
            send_completed_websocket_response(&mut second_websocket, "resp_c").await;
        });

        let client = authenticated_http_test_client(format!("http://{addr}/responses"));
        let context = http_test_context();
        let first_request = buffered_request_with_texts(&["one"]);
        let first_candidate = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &first_request,
            true,
        );
        let first_response = client
            .post_codex_with_transport(
                &first_request,
                &context,
                Some(&first_candidate),
                crate::config::CodexTransport::WebSocket,
            )
            .await
            .unwrap();
        let first_socket_id = first_response
            .socket_id
            .expect("first socket must be reusable");
        super::super::update_continuation_from_upstream(
            &context,
            &first_candidate,
            &first_request,
            &first_response.body,
            first_response.socket_id,
        );

        let second_request = buffered_request_with_texts(&["one", "two"]);
        let second_candidate = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &second_request,
            true,
        );
        assert_eq!(second_candidate.origin_socket_id(), Some(first_socket_id));
        super::super::websocket::invalidate_pool_for_owner(&owner);
        let second_response = client
            .post_codex_with_transport(
                &second_request,
                &context,
                Some(&second_candidate),
                crate::config::CodexTransport::WebSocket,
            )
            .await
            .unwrap();
        let second_socket_id = second_response
            .socket_id
            .expect("full-context retry socket must be reusable");
        assert_ne!(second_socket_id, first_socket_id);
        super::super::update_continuation_from_upstream(
            &context,
            &second_candidate,
            &second_request,
            &second_response.body,
            second_response.socket_id,
        );

        let third_request = buffered_request_with_texts(&["one", "two", "three"]);
        let third_candidate = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &third_request,
            true,
        );
        assert_eq!(
            third_candidate.candidate().previous_response_id.as_deref(),
            Some("resp_b")
        );
        assert_eq!(third_candidate.origin_socket_id(), Some(second_socket_id));
        let third_response = client
            .post_codex_with_transport(
                &third_request,
                &context,
                Some(&third_candidate),
                crate::config::CodexTransport::WebSocket,
            )
            .await
            .unwrap();
        assert_eq!(third_response.socket_id, Some(second_socket_id));

        let first_payload = request_rx.recv().await.unwrap();
        let retry_payload = request_rx.recv().await.unwrap();
        let continued_payload = request_rx.recv().await.unwrap();
        assert!(first_payload.get("previous_response_id").is_none());
        assert_eq!(first_payload["input"].as_array().unwrap().len(), 1);
        assert!(retry_payload.get("previous_response_id").is_none());
        assert_eq!(retry_payload["input"].as_array().unwrap().len(), 2);
        assert_eq!(continued_payload["previous_response_id"], "resp_b");
        assert_eq!(continued_payload["input"].as_array().unwrap().len(), 1);
        server.await.unwrap();

        super::super::websocket::invalidate_pool_for_owner(&owner);
        super::super::continuation::abort_continuation_for_owner(&third_candidate);
    }

    #[tokio::test]
    async fn buffered_nested_missing_response_retries_once_without_stale_previous_id() {
        let _registry_guard =
            super::super::continuation::lock_continuation_registry_for_async_tests().await;
        let _pool_guard = super::super::websocket::lock_codex_websocket_pool_for_tests().await;
        let owner = ContinuationOwner::Main("buffered-nested-recovery-session".to_string());
        super::super::continuation::clear_continuation_for_owner(Some(&owner));
        super::super::websocket::invalidate_pool_for_owner(&owner);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (request_tx, mut request_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let (first_socket, _) = listener.accept().await.unwrap();
            let mut first_websocket = tokio_tungstenite::accept_async(first_socket).await.unwrap();
            request_tx
                .send(next_websocket_json(&mut first_websocket).await)
                .unwrap();
            send_completed_websocket_response(&mut first_websocket, "resp_nested_origin").await;
            request_tx
                .send(next_websocket_json(&mut first_websocket).await)
                .unwrap();
            send_nested_previous_response_missing(&mut first_websocket).await;

            let (retry_socket, _) = listener.accept().await.unwrap();
            let mut retry_websocket = tokio_tungstenite::accept_async(retry_socket).await.unwrap();
            request_tx
                .send(next_websocket_json(&mut retry_websocket).await)
                .unwrap();
            send_nested_previous_response_missing(&mut retry_websocket).await;
            assert!(
                tokio::time::timeout(Duration::from_millis(1_200), listener.accept())
                    .await
                    .is_err(),
                "nested missing-response recovery must not open a third socket"
            );
        });

        let client = authenticated_http_test_client(format!("http://{addr}/responses"));
        let context = http_test_context();
        let first_request = buffered_request_with_texts(&["one"]);
        let first_candidate = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &first_request,
            true,
        );
        let first_response = client
            .post_codex_with_transport(
                &first_request,
                &context,
                Some(&first_candidate),
                crate::config::CodexTransport::WebSocket,
            )
            .await
            .unwrap();
        super::super::update_continuation_from_upstream(
            &context,
            &first_candidate,
            &first_request,
            &first_response.body,
            first_response.socket_id,
        );

        let second_request = buffered_request_with_texts(&["one", "two"]);
        let second_candidate = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &second_request,
            true,
        );
        assert_eq!(
            second_candidate.candidate().previous_response_id.as_deref(),
            Some("resp_nested_origin")
        );
        let error = match client
            .post_codex_with_transport(
                &second_request,
                &context,
                Some(&second_candidate),
                crate::config::CodexTransport::WebSocket,
            )
            .await
        {
            Ok(_) => {
                panic!("the bounded full-context retry must surface a repeated nested failure")
            }
            Err(error) => error,
        };
        assert_eq!(error.detail.as_deref(), Some("previous_response_not_found"));

        let first_payload = request_rx.recv().await.unwrap();
        let continued_payload = request_rx.recv().await.unwrap();
        let retry_payload = request_rx.recv().await.unwrap();
        assert!(first_payload.get("previous_response_id").is_none());
        assert_eq!(
            continued_payload["previous_response_id"],
            "resp_nested_origin"
        );
        assert_eq!(continued_payload["input"].as_array().unwrap().len(), 1);
        assert!(retry_payload.get("previous_response_id").is_none());
        assert_eq!(retry_payload["input"].as_array().unwrap().len(), 2);
        assert!(request_rx.try_recv().is_err());
        server.await.unwrap();

        super::super::websocket::invalidate_pool_for_owner(&owner);
        super::super::continuation::abort_continuation_for_owner(&second_candidate);
    }

    #[tokio::test]
    async fn live_nested_missing_response_retries_once_without_stale_previous_id() {
        let _registry_guard =
            super::super::continuation::lock_continuation_registry_for_async_tests().await;
        let _pool_guard = super::super::websocket::lock_codex_websocket_pool_for_tests().await;
        let owner = ContinuationOwner::Agent(
            "live-nested-recovery-session".to_string(),
            "live-nested-recovery-agent".to_string(),
        );
        super::super::continuation::clear_continuation_for_owner(Some(&owner));
        super::super::websocket::invalidate_pool_for_owner(&owner);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (request_tx, mut request_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let (first_socket, _) = listener.accept().await.unwrap();
            let mut first_websocket = tokio_tungstenite::accept_async(first_socket).await.unwrap();
            request_tx
                .send(next_websocket_json(&mut first_websocket).await)
                .unwrap();
            send_completed_websocket_response(&mut first_websocket, "resp_live_nested_origin")
                .await;
            request_tx
                .send(next_websocket_json(&mut first_websocket).await)
                .unwrap();
            send_nested_previous_response_missing(&mut first_websocket).await;

            let (retry_socket, _) = listener.accept().await.unwrap();
            let mut retry_websocket = tokio_tungstenite::accept_async(retry_socket).await.unwrap();
            request_tx
                .send(next_websocket_json(&mut retry_websocket).await)
                .unwrap();
            send_nested_previous_response_missing(&mut retry_websocket).await;
            assert!(
                tokio::time::timeout(Duration::from_millis(1_200), listener.accept())
                    .await
                    .is_err(),
                "live nested missing-response recovery must not open a third socket"
            );
        });

        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )));
        let context = http_test_context();
        let first_request = buffered_request_with_texts(&["one"]);
        let first_candidate = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &first_request,
            true,
        );
        let first_response = client
            .post_codex_with_transport(
                &first_request,
                &context,
                Some(&first_candidate),
                crate::config::CodexTransport::WebSocket,
            )
            .await
            .unwrap();
        super::super::update_continuation_from_upstream(
            &context,
            &first_candidate,
            &first_request,
            &first_response.body,
            first_response.socket_id,
        );

        let second_request = buffered_request_with_texts(&["one", "two"]);
        let second_candidate = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &second_request,
            true,
        );
        assert_eq!(
            second_candidate.candidate().previous_response_id.as_deref(),
            Some("resp_live_nested_origin")
        );
        let mut events = client
            .stream_codex_websocket_events_for_owner(
                &second_request,
                &context,
                Some(&second_candidate),
            )
            .await
            .unwrap();
        let error = events.recv().await.unwrap().unwrap_err();
        assert_eq!(error.detail.as_deref(), Some("previous_response_not_found"));
        assert!(events.had_intervening_failure());
        assert_eq!(events.socket_id(), None);

        let first_payload = request_rx.recv().await.unwrap();
        let continued_payload = request_rx.recv().await.unwrap();
        let retry_payload = request_rx.recv().await.unwrap();
        assert!(first_payload.get("previous_response_id").is_none());
        assert_eq!(
            continued_payload["previous_response_id"],
            "resp_live_nested_origin"
        );
        assert_eq!(continued_payload["input"].as_array().unwrap().len(), 1);
        assert!(retry_payload.get("previous_response_id").is_none());
        assert_eq!(retry_payload["input"].as_array().unwrap().len(), 2);
        assert!(request_rx.try_recv().is_err());
        server.await.unwrap();

        super::super::websocket::invalidate_pool_for_owner(&owner);
        super::super::continuation::abort_continuation_for_owner(&second_candidate);
    }

    #[tokio::test]
    async fn live_missing_origin_retries_once_with_full_context_and_actual_socket() {
        let _registry_guard =
            super::super::continuation::lock_continuation_registry_for_async_tests().await;
        let _pool_guard = super::super::websocket::lock_codex_websocket_pool_for_tests().await;
        let owner = ContinuationOwner::Main("live-recovery-session".to_string());
        super::super::continuation::clear_continuation_for_owner(Some(&owner));
        super::super::websocket::invalidate_pool_for_owner(&owner);
        let request = buffered_request_with_texts(&["one", "two"]);
        let reserved = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &request,
            true,
        );
        let continuation = super::super::continuation::ContinuationReservation::new(
            super::super::continuation::ContinuationCandidate {
                turn_id: reserved.turn_id(),
                previous_response_id: Some("resp_missing".to_string()),
                input_delta: Some(vec![request.input.last().unwrap().clone()]),
                input_delta_count: 1,
                disabled_reason: None,
            },
            Some(owner.clone()),
            Some(u64::MAX),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (payload_tx, payload_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            payload_tx
                .send(next_websocket_json(&mut websocket).await)
                .unwrap();
            send_completed_websocket_response(&mut websocket, "resp_live_retry").await;
            assert!(
                tokio::time::timeout(Duration::from_millis(100), listener.accept())
                    .await
                    .is_err()
            );
        });

        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )));
        let mut events = client
            .stream_codex_websocket_events_for_owner(
                &request,
                &http_test_context(),
                Some(&continuation),
            )
            .await
            .unwrap();
        let terminal = events.recv().await.unwrap().unwrap();
        assert_eq!(terminal["type"], "response.completed");
        assert!(events.had_intervening_failure());
        let socket_id = events
            .socket_id()
            .expect("successful internal retry must publish its socket");
        let payload = payload_rx.await.unwrap();
        assert!(payload.get("previous_response_id").is_none());
        assert_eq!(payload["input"].as_array().unwrap().len(), 2);
        server.await.unwrap();
        assert_eq!(
            super::super::websocket::pooled_socket_id_for_tests(&owner),
            Some(socket_id)
        );

        super::super::websocket::invalidate_pool_for_owner(&owner);
        super::super::continuation::abort_continuation_for_owner(&reserved);
    }

    #[tokio::test]
    async fn public_ownerless_candidate_never_writes_previous_id_to_websocket() {
        let _pool_guard = super::super::websocket::lock_codex_websocket_pool_for_tests().await;
        super::super::websocket::clear_codex_websocket_pool_for_tests();
        let request = buffered_request_with_texts(&["one", "two"]);
        let continuation = super::super::continuation::ContinuationCandidate {
            turn_id: Some(17),
            previous_response_id: Some("resp_unproven".to_string()),
            input_delta: Some(vec![request.input.last().unwrap().clone()]),
            input_delta_count: 1,
            disabled_reason: None,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (payload_tx, payload_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            payload_tx
                .send(next_websocket_json(&mut websocket).await)
                .unwrap();
            send_completed_websocket_response(&mut websocket, "resp_public_full_context").await;
            assert!(
                tokio::time::timeout(Duration::from_millis(100), listener.accept())
                    .await
                    .is_err(),
                "an ownerless stale candidate must use one full-context socket"
            );
        });

        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )));
        let mut context = http_test_context();
        context.session_id = Some("must-not-be-derived-as-owner".to_string());
        let mut events = client
            .stream_codex_websocket_events(&request, &context, Some(&continuation))
            .await
            .unwrap();
        let terminal = events.recv().await.unwrap().unwrap();
        assert_eq!(terminal["type"], "response.completed");

        let payload = payload_rx.await.unwrap();
        assert!(payload.get("previous_response_id").is_none());
        assert_eq!(payload["input"].as_array().unwrap().len(), 2);
        server.await.unwrap();
        super::super::websocket::clear_codex_websocket_pool_for_tests();
    }

    #[tokio::test]
    async fn live_missing_origin_does_not_enter_second_full_context_loop() {
        let _registry_guard =
            super::super::continuation::lock_continuation_registry_for_async_tests().await;
        let _pool_guard = super::super::websocket::lock_codex_websocket_pool_for_tests().await;
        let owner = ContinuationOwner::Main("live-bounded-recovery-session".to_string());
        super::super::continuation::clear_continuation_for_owner(Some(&owner));
        super::super::websocket::invalidate_pool_for_owner(&owner);
        let request = buffered_request_with_texts(&["one", "two"]);
        let reserved = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &request,
            true,
        );
        let continuation = super::super::continuation::ContinuationReservation::new(
            super::super::continuation::ContinuationCandidate {
                turn_id: reserved.turn_id(),
                previous_response_id: Some("resp_missing".to_string()),
                input_delta: Some(vec![request.input.last().unwrap().clone()]),
                input_delta_count: 1,
                disabled_reason: None,
            },
            Some(owner.clone()),
            Some(u64::MAX),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (payload_tx, payload_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            payload_tx
                .send(next_websocket_json(&mut websocket).await)
                .unwrap();
            websocket.close(None).await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(150), listener.accept())
                    .await
                    .is_err()
            );
        });

        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )));
        let mut events = client
            .stream_codex_websocket_events_for_owner(
                &request,
                &http_test_context(),
                Some(&continuation),
            )
            .await
            .unwrap();
        let error = events.recv().await.unwrap().unwrap_err();
        assert_eq!(
            error.detail.as_deref(),
            Some(super::super::websocket::WEBSOCKET_MISSING_TERMINAL_DETAIL)
        );
        assert!(events.had_intervening_failure());
        assert_eq!(events.socket_id(), None);
        let payload = payload_rx.await.unwrap();
        assert!(payload.get("previous_response_id").is_none());
        assert_eq!(payload["input"].as_array().unwrap().len(), 2);
        server.await.unwrap();

        super::super::websocket::invalidate_pool_for_owner(&owner);
        super::super::continuation::abort_continuation_for_owner(&reserved);
    }

    #[tokio::test]
    async fn dropping_live_receiver_clears_reserved_turn() {
        let _registry_guard =
            super::super::continuation::lock_continuation_registry_for_async_tests().await;
        let _pool_guard = super::super::websocket::lock_codex_websocket_pool_for_tests().await;
        let owner = ContinuationOwner::Main("live-drop-session".to_string());
        super::super::continuation::clear_continuation_for_owner(Some(&owner));
        super::super::websocket::invalidate_pool_for_owner(&owner);
        let request = buffered_request_with_texts(&["one"]);
        let continuation = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &request,
            true,
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (request_seen_tx, request_seen_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            let _ = next_websocket_json(&mut websocket).await;
            request_seen_tx.send(()).unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            let _ = websocket.close(None).await;
        });

        let events = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )))
        .stream_codex_websocket_events_for_owner(
            &request,
            &http_test_context(),
            Some(&continuation),
        )
        .await
        .unwrap();
        request_seen_rx.await.unwrap();
        drop(events);

        tokio::time::timeout(Duration::from_secs(1), async {
            while super::super::continuation::is_current_turn_for_owner(&continuation) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping the live receiver must clear its reserved turn");
        server.await.unwrap();
        super::super::websocket::invalidate_pool_for_owner(&owner);
    }

    #[tokio::test]
    async fn dropping_retry_handoff_receiver_preserves_reserved_turn() {
        let _registry_guard =
            super::super::continuation::lock_continuation_registry_for_async_tests().await;
        let _pool_guard = super::super::websocket::lock_codex_websocket_pool_for_tests().await;
        let owner = ContinuationOwner::Main("live-retry-handoff-session".to_string());
        super::super::continuation::clear_continuation_for_owner(Some(&owner));
        super::super::websocket::invalidate_pool_for_owner(&owner);
        let request = buffered_request_with_texts(&["one"]);
        let continuation = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &request,
            true,
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (request_seen_tx, request_seen_rx) = tokio::sync::oneshot::channel();
        let (socket_closed_tx, socket_closed_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            let _ = next_websocket_json(&mut websocket).await;
            request_seen_tx.send(()).unwrap();
            while websocket.next().await.is_some() {}
            socket_closed_tx.send(()).unwrap();
        });

        let events = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )))
        .stream_codex_websocket_events_for_owner(
            &request,
            &http_test_context(),
            Some(&continuation),
        )
        .await
        .unwrap();
        request_seen_rx.await.unwrap();
        events.mark_provider_retry_handoff();
        drop(events);

        tokio::time::timeout(Duration::from_secs(1), socket_closed_rx)
            .await
            .expect("marked receiver drop must close only the abandoned attempt socket")
            .expect("socket-close acknowledgement sender dropped");
        assert!(super::super::continuation::is_current_turn_for_owner(
            &continuation
        ));
        server.await.unwrap();
        super::super::continuation::abort_continuation_for_owner(&continuation);
        super::super::websocket::invalidate_pool_for_owner(&owner);
    }

    #[tokio::test]
    async fn delayed_retry_handoff_cleanup_preserves_replacement_state_and_socket() {
        let _registry_guard =
            super::super::continuation::lock_continuation_registry_for_async_tests().await;
        let _pool_guard = super::super::websocket::lock_codex_websocket_pool_for_tests().await;
        let owner = ContinuationOwner::Main("live-retry-cleanup-race-session".to_string());
        super::super::continuation::clear_continuation_for_owner(Some(&owner));
        super::super::websocket::invalidate_pool_for_owner(&owner);
        let request = buffered_request_with_texts(&["one"]);
        let continuation = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &request,
            true,
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (release_replacement_tx, release_replacement_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (first_socket, _) = listener.accept().await.unwrap();
            let mut first_websocket = tokio_tungstenite::accept_async(first_socket).await.unwrap();
            let _ = next_websocket_json(&mut first_websocket).await;
            send_completed_websocket_response(&mut first_websocket, "resp_attempt_a").await;
            drop(first_websocket);

            let (replacement_socket, _) = listener.accept().await.unwrap();
            let mut replacement_websocket = tokio_tungstenite::accept_async(replacement_socket)
                .await
                .unwrap();
            let _ = next_websocket_json(&mut replacement_websocket).await;
            send_completed_websocket_response(&mut replacement_websocket, "resp_attempt_b").await;
            let _ = release_replacement_rx.await;
        });
        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )));

        let mut attempt_a = client
            .stream_codex_websocket_events_for_owner(
                &request,
                &http_test_context(),
                Some(&continuation),
            )
            .await
            .unwrap();
        let terminal_a = attempt_a.recv().await.unwrap().unwrap();
        assert_eq!(terminal_a["response"]["id"], "resp_attempt_a");
        let socket_a = attempt_a.socket_id().expect("attempt A socket ID");
        super::super::websocket::invalidate_codex_websocket_pool_socket(
            &continuation,
            Some(socket_a),
        );

        let mut attempt_b = client
            .stream_codex_websocket_events_for_owner(
                &request,
                &http_test_context(),
                Some(&continuation),
            )
            .await
            .unwrap();
        let terminal_b = attempt_b.recv().await.unwrap().unwrap();
        assert_eq!(terminal_b["response"]["id"], "resp_attempt_b");
        let socket_b = attempt_b.socket_id().expect("attempt B socket ID");
        assert_ne!(socket_a, socket_b);
        super::super::continuation::record_continuation_for_owner(
            &continuation,
            &request,
            Some("resp_attempt_b"),
            Some(socket_b),
            &[],
        );

        let (_handoff_tx, handoff_rx) =
            tokio::sync::mpsc::channel::<Result<serde_json::Value, CodexError>>(1);
        let (handoff_stream, handoff_publisher) =
            super::super::websocket::CodexWebSocketEventStream::pending(handoff_rx);
        handoff_stream.mark_provider_retry_handoff();
        let cleanup_barrier = Arc::new(tokio::sync::Barrier::new(2));
        let cleanup_task_barrier = cleanup_barrier.clone();
        let cleanup_continuation = continuation.clone();
        let cleanup = tokio::spawn(async move {
            cleanup_task_barrier.wait().await;
            super::super::websocket::invalidate_codex_websocket_pool_socket(
                &cleanup_continuation,
                Some(socket_a),
            );
            abort_abandoned_live_continuation(Some(&cleanup_continuation), &handoff_publisher);
        });

        cleanup_barrier.wait().await;
        cleanup.await.unwrap();
        assert!(super::super::continuation::is_current_turn_for_owner(
            &continuation
        ));
        assert!(super::super::continuation::has_continuation_for_owner_for_tests(&owner));
        assert_eq!(
            super::super::websocket::pooled_socket_id_for_tests(&owner),
            Some(socket_b)
        );

        let _ = release_replacement_tx.send(());
        server.await.unwrap();
        super::super::continuation::abort_continuation_for_owner(&continuation);
        super::super::websocket::invalidate_pool_for_owner(&owner);
    }

    #[tokio::test]
    async fn live_auto_does_not_fallback_after_staged_opening_metadata() {
        use super::super::continuation::{self, continuation_candidate_for_owner};
        use tokio_tungstenite::tungstenite::Message;
        let _registry_guard = continuation::lock_continuation_registry_for_async_tests().await;
        let _pool_guard = super::super::websocket::lock_codex_websocket_pool_for_tests().await;
        let owner = ContinuationOwner::Main("auto-staged-opening-metadata".into());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (done, finished) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            let _ = next_websocket_json(&mut ws).await;
            send_completed_websocket_response(&mut ws, "origin").await;
            assert_eq!(
                next_websocket_json(&mut ws).await["previous_response_id"],
                "origin"
            );
            ws.send(Message::Text(
                r#"{"type":"response.created","response":{"id":"tentative"}}"#.into(),
            ))
            .await
            .unwrap();
            send_nested_previous_response_missing(&mut ws).await;
            drop(ws);

            let (mut upgrade, _) = listener.accept().await.unwrap();
            assert!(read_http_request(&mut upgrade).await.starts_with(b"GET "));
            upgrade
                .write_all(
                    b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            drop(upgrade);

            tokio::select! {
                biased;
                extra = listener.accept() => {
                    let (mut http, _) = extra.unwrap();
                    assert!(read_http_request(&mut http).await.starts_with(b"POST "));
                    http.write_all(b"HTTP/1.1 418 Fixture\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await.unwrap();
                    true
                },
                _ = finished => false,
            }
        });
        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{address}/responses"
        )));
        let context = http_test_context();
        let first = buffered_request_with_texts(&["one"]);
        let initial = continuation_candidate_for_owner(Some(&owner), &first, true);
        let response = client
            .post_codex_with_transport(
                &first,
                &context,
                Some(&initial),
                crate::config::CodexTransport::WebSocket,
            )
            .await
            .unwrap();
        continuation::record_continuation_for_owner(
            &initial,
            &first,
            Some("origin"),
            response.socket_id,
            &[],
        );

        let next = buffered_request_with_texts(&["one", "two"]);
        let active = continuation_candidate_for_owner(Some(&owner), &next, true);
        let error = tokio::time::timeout(Duration::from_secs(120), async {
            match client
                .stream_codex_auto_events_for_owner(&next, &context, Some(&active))
                .await
            {
                Ok(mut events) => loop {
                    match events.recv().await {
                        Some(Err(error)) => break error,
                        Some(Ok(_)) => {}
                        None => panic!("expected replacement upgrade failure"),
                    }
                },
                Err(error) => error,
            }
        })
        .await
        .expect("Auto boundary watchdog");
        let _ = done.send(());
        assert!(
            !server.await.unwrap(),
            "an opening WS event must still prohibit HTTP fallback while its metadata is staged"
        );
        assert_eq!(error.origin, CodexErrorOrigin::WebSocketHandshake);
        assert_eq!(error.status, 400);
    }

    #[tokio::test]
    async fn auto_clears_missing_origin_before_ordinary_http_fallback() {
        let _registry_guard =
            super::super::continuation::lock_continuation_registry_for_async_tests().await;
        let _pool_guard = super::super::websocket::lock_codex_websocket_pool_for_tests().await;
        let owner = ContinuationOwner::Agent(
            "auto-recovery-session".to_string(),
            "auto-recovery-agent".to_string(),
        );
        super::super::continuation::clear_continuation_for_owner(Some(&owner));
        super::super::websocket::invalidate_pool_for_owner(&owner);
        let request = buffered_request_with_texts(&["one", "two"]);
        let reserved = super::super::continuation::continuation_candidate_for_owner(
            Some(&owner),
            &request,
            true,
        );
        let continuation = super::super::continuation::ContinuationReservation::new(
            super::super::continuation::ContinuationCandidate {
                turn_id: reserved.turn_id(),
                previous_response_id: Some("resp_missing".to_string()),
                input_delta: Some(vec![request.input.last().unwrap().clone()]),
                input_delta_count: 1,
                disabled_reason: None,
            },
            Some(owner.clone()),
            Some(u64::MAX),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut websocket, _) = listener.accept().await.unwrap();
            let websocket_request = read_http_request(&mut websocket).await;
            assert!(String::from_utf8_lossy(&websocket_request).starts_with("GET "));
            websocket
                .write_all(
                    b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            drop(websocket);

            let (mut http, _) = listener.accept().await.unwrap();
            let http_request = read_http_request(&mut http).await;
            let body_start = http_request
                .windows(4)
                .position(|part| part == b"\r\n\r\n")
                .unwrap()
                + 4;
            let body: serde_json::Value =
                serde_json::from_slice(&http_request[body_start..]).unwrap();
            assert!(body.get("previous_response_id").is_none());
            assert_eq!(body["input"].as_array().unwrap().len(), 2);
            let response_body =
                b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_http\"}}\n\n";
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                response_body.len()
            );
            http.write_all(response.as_bytes()).await.unwrap();
            http.write_all(response_body).await.unwrap();
        });

        let response = authenticated_http_test_client(format!("http://{addr}/responses"))
            .post_codex_with_transport(
                &request,
                &http_test_context(),
                Some(&continuation),
                crate::config::CodexTransport::Auto,
            )
            .await
            .unwrap();
        assert_eq!(response.transport, ActualTransport::Http);
        assert_eq!(response.socket_id, None);
        server.await.unwrap();

        super::super::websocket::invalidate_pool_for_owner(&owner);
        super::super::continuation::abort_continuation_for_owner(&reserved);
    }

    #[tokio::test]
    async fn wave3b_primary_error_prevents_refresh_from_expired_legacy() {
        use super::super::auth::token_store::CodexTokenStore;
        use crate::auth::{KeychainFileAuthStore, SystemKeychain, write_atomically};
        let temp = tempfile::tempdir().unwrap();
        let primary = temp.path().join("primary.json");
        std::fs::create_dir(&primary).unwrap();
        let legacy = temp.path().join("legacy.json");
        let expired = StoredAuth {
            expires: 0,
            refresh: "fixture-refresh".into(),
            ..http_test_auth()
        };
        write_atomically(legacy.to_str().unwrap(), &expired).unwrap();
        let original = std::fs::read(&legacy).unwrap();
        let issuer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let store = CodexTokenStore::new(KeychainFileAuthStore::new(
            primary.to_string_lossy().into_owned(),
            legacy.to_string_lossy().into_owned(),
            "fixture-service",
            "fixture-account",
            false,
            SystemKeychain,
        ));
        let auth = Arc::new(CodexAuthManager::with_test_issuer(
            store,
            format!("http://{}/token", issuer.local_addr().unwrap()),
        ));
        let error = tokio::select! {
            biased;
            _ = issuer.accept() => panic!("a primary I/O failure authorized a different refresh credential"),
            result = auth.get_auth_shared() => result.unwrap_err(),
        };
        assert!(error.downcast_ref::<std::io::Error>().is_some());
        assert!(primary.is_dir());
        assert_eq!(std::fs::read(&legacy).unwrap(), original);
    }

    #[tokio::test]
    async fn wave3b_messages_observe_generation_without_early_attempt_metadata() {
        use crate::monitor::{EndpointKind, MonitorHandle};
        use tokio_tungstenite::tungstenite::Message;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )));
        let mut ctx = http_test_context();
        let monitor = MonitorHandle::default();
        monitor.request_started(&ctx.req_id, None, None, EndpointKind::Messages);
        ctx.monitor = Some(monitor.clone());
        let mut events = client
            .stream_codex_websocket_events_for_owner(&buffered_test_request(), &ctx, None)
            .await
            .unwrap();
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        next_websocket_json(&mut ws).await;
        let ping = vec![1];
        ws.send(Message::Ping(ping.clone())).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            Message::Pong(ping),
        );
        assert!(monitor.snapshot().active[0].generation_started_at.is_none());
        ws.send(Message::Text(
            r#"{"type":"response.created","response":{"id":"fixture-staged"}}"#.into(),
        ))
        .await
        .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(150), events.recv())
                .await
                .is_err()
        );
        assert!(monitor.snapshot().active[0].generation_started_at.is_some());
        send_completed_websocket_response(&mut ws, "fixture-staged").await;
        assert_eq!(
            events.recv().await.unwrap().unwrap()["type"],
            "response.created"
        );
        assert_eq!(
            events.recv().await.unwrap().unwrap()["type"],
            "response.completed"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn blocking_upgrade_auth_read_allows_neighbor_and_cancels_before_connect() {
        use super::super::auth::token_store::CodexTokenStore;
        use super::super::websocket::CodexWebSocketEventStream;
        use crate::auth::{KeychainFileAuthStore, SystemKeychain};
        use tokio::sync::oneshot;

        let runtime_thread = std::thread::current().id();
        let (entered, reading) = oneshot::channel();
        let (release, paused) = std::sync::mpsc::channel();
        let (finished, read_done) = oneshot::channel();
        let first = Mutex::new(Some((entered, paused, finished)));
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("auth.json").to_string_lossy().into_owned();
        let store = KeychainFileAuthStore::new(
            path.clone(),
            path,
            "fixture-service",
            "fixture-account",
            true,
            SystemKeychain,
        )
        .with_blocking_keychain_reader(move |service, account| {
            assert_eq!((service, account), ("fixture-service", "fixture-account"));
            let first = first.lock().unwrap().take();
            if let Some((entered, paused, finished)) = first {
                let thread = std::thread::current().id();
                entered.send(thread).unwrap();
                // Report an inline read without deadlocking the RED test's runtime.
                anyhow::ensure!(thread != runtime_thread, "read ran on the runtime worker");
                paused.recv()?;
                finished.send(()).unwrap();
            }
            Ok(Some(serde_json::to_string(&http_test_auth())?))
        });
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = http_test_client(
            format!("http://{}/responses", origin.local_addr().unwrap()),
            1_000,
        );
        Arc::get_mut(&mut client.websocket_proxy_config)
            .unwrap()
            .use_isolated_connect_gate();
        client.auth_manager = Arc::new(CodexAuthManager::with_test_issuer(
            CodexTokenStore::new(store),
            format!("http://{}/token", issuer.local_addr().unwrap()),
        ));
        let client = Arc::new(client);
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let (rx, publisher) = CodexWebSocketEventStream::pending(rx);
        let tx = publisher.sender(tx);
        let coordinator = tokio::spawn({
            let client = Arc::clone(&client);
            async move {
                client
                    .coordinate_live_websocket_events(
                        Arc::new(buffered_request_with_texts(&["cancelled fixture"])),
                        http_test_context(),
                        None,
                        http_test_auth(),
                        tx,
                        publisher,
                        LiveWebSocketConsumer::Raw,
                        None,
                    )
                    .await;
            }
        });

        tokio::time::timeout(Duration::from_secs(3), async {
            assert_ne!(
                reading.await.unwrap(),
                runtime_thread,
                "Keychain preflight blocked the runtime worker"
            );
            let mut neighbor = client
                .stream_codex_websocket_events(
                    &buffered_request_with_texts(&["neighbor fixture"]),
                    &http_test_context(),
                    None,
                )
                .await
                .unwrap();
            let (socket, _) = origin.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            assert_eq!(
                next_websocket_json(&mut ws).await["input"][0]["content"][0]["text"],
                "neighbor fixture"
            );
            send_completed_websocket_response(&mut ws, "neighbor-completed").await;
            assert_eq!(
                neighbor.recv().await.unwrap().unwrap()["response"]["id"],
                "neighbor-completed"
            );

            drop(rx);
            coordinator.await.unwrap();
            release.send(()).unwrap();
            read_done.await.unwrap();
            assert!(futures_util::FutureExt::now_or_never(origin.accept()).is_none());
            assert!(futures_util::FutureExt::now_or_never(issuer.accept()).is_none());
        })
        .await
        .expect("neighbor and cancellation must finish while Keychain preflight is paused");
    }

    #[tokio::test]
    async fn queued_websocket_upgrade_respects_profile_changes() {
        use super::super::auth::token_store::CodexTokenStore;
        use crate::auth::{KeychainFileAuthStore, SystemKeychain};
        for change in [ProfileChange::Logout, ProfileChange::Login] {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("auth.json").to_string_lossy().into_owned();
            let store = || {
                CodexTokenStore::new(KeychainFileAuthStore::new(
                    path.clone(),
                    path.clone(),
                    "fixture-service",
                    "fixture-account",
                    false,
                    SystemKeychain,
                ))
            };
            store().save_auth(http_test_auth()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let issuer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mut client = http_test_client(format!("http://{addr}/responses"), 1_000);
            Arc::get_mut(&mut client.websocket_proxy_config)
                .unwrap()
                .use_isolated_connect_gate();
            client.auth_manager = Arc::new(CodexAuthManager::with_test_issuer(
                store(),
                format!("http://{}/token", issuer.local_addr().unwrap()),
            ));
            let client = Arc::new(client);
            let request = buffered_test_request();
            let ctx = http_test_context();

            let mut active = client
                .stream_codex_websocket_events(&request, &ctx, None)
                .await
                .unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            next_websocket_json(&mut ws).await;
            // Start the queue at a known virtual instant independent of the
            // wall time it took to establish the first loopback connection.
            tokio::time::pause();
            client
                .websocket_proxy_config
                .begin_test_connect_window()
                .await;
            let window_started = tokio::time::Instant::now();
            let mut queued = client
                .stream_codex_websocket_events(&request, &ctx, None)
                .await
                .unwrap();
            // stream_codex_websocket_events pins the request snapshot before
            // returning; let the coordinator run up to the admission timer.
            tokio::task::yield_now().await;
            assert_eq!(window_started.elapsed(), Duration::ZERO);
            match change {
                ProfileChange::Logout => store().clear_auth().unwrap(),
                ProfileChange::Login => store()
                    .save_auth(StoredAuth {
                        access: "replacement-token".into(),
                        account_id: Some("replacement-account".into()),
                        ..http_test_auth()
                    })
                    .unwrap(),
                ProfileChange::None => unreachable!(),
            }
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::time::resume();
            let result = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::select! {
                    biased;
                    accepted = listener.accept() => {
                        let (mut socket, _) = accepted.unwrap();
                        assert!(read_http_request(&mut socket).await.starts_with(b"GET "));
                        Err("the queued request sent a new WebSocket Upgrade after the profile changed")
                    }
                    _ = issuer.accept() => Err("the queued request attempted an authorization exchange"),
                    event = queued.recv() => Ok(event.unwrap().unwrap_err().origin),
                }
            }).await.unwrap();
            send_completed_websocket_response(&mut ws, "already-started-fixture").await;
            assert_eq!(
                active.recv().await.unwrap().unwrap()["response"]["id"],
                "already-started-fixture"
            );
            assert_eq!(result, Ok(CodexErrorOrigin::Auth));
        }
    }

    #[tokio::test]
    async fn wave3b_upgrade_cooldown_does_not_send_after_logout_or_profile_change() {
        use super::super::auth::token_store::CodexTokenStore;
        use crate::auth::{KeychainFileAuthStore, SystemKeychain};
        use tokio_tungstenite::tungstenite::Message;
        for change in [ProfileChange::Logout, ProfileChange::Login] {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("auth.json").to_string_lossy().into_owned();
            let store = || {
                CodexTokenStore::new(KeychainFileAuthStore::new(
                    path.clone(),
                    path.clone(),
                    "fixture-service",
                    "fixture-account",
                    false,
                    SystemKeychain,
                ))
            };
            store().save_auth(http_test_auth()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mut client = http_test_client(format!("http://{addr}/responses"), 1_000);
            let issuer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            client.auth_manager = Arc::new(CodexAuthManager::with_test_issuer(
                store(),
                format!("http://{}/token", issuer.local_addr().unwrap()),
            ));
            let client = Arc::new(client);
            let request = buffered_test_request();
            let ctx = http_test_context();
            let mut current = client
                .stream_codex_websocket_events(&request, &ctx, None)
                .await
                .unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            next_websocket_json(&mut ws).await;
            ws.send(Message::Text(
                r#"{"type":"response.output_text.delta","delta":"fixture"}"#.into(),
            ))
            .await
            .unwrap();
            assert_eq!(current.recv().await.unwrap().unwrap()["delta"], "fixture");

            let mut pending = client
                .stream_codex_websocket_events(&request, &ctx, None)
                .await
                .unwrap();
            let (mut upgrade, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut upgrade).await;
            assert!(String::from_utf8_lossy(&request).contains("authorization: Bearer test"));
            upgrade
                .write_all(
                    b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            drop(upgrade);
            match change {
                ProfileChange::Logout => store().clear_auth().unwrap(),
                ProfileChange::Login => store()
                    .save_auth(StoredAuth {
                        access: "replacement-token".into(),
                        account_id: Some("replacement-account".into()),
                        ..http_test_auth()
                    })
                    .unwrap(),
                ProfileChange::None => unreachable!(),
            }
            send_completed_websocket_response(&mut ws, "original-fixture").await;
            assert_eq!(
                current.recv().await.unwrap().unwrap()["response"]["id"],
                "original-fixture"
            );
            let error = tokio::time::timeout(Duration::from_secs(8), async {
                tokio::select! {
                    biased;
                    _ = listener.accept() => panic!("a new WebSocket Upgrade crossed the login boundary"),
                    _ = issuer.accept() => panic!("the Upgrade retry must not refresh authorization"),
                    item = pending.recv() => item.unwrap().unwrap_err(),
                }
            }).await.unwrap();
            assert_eq!(error.origin, CodexErrorOrigin::Auth);
        }
    }

    #[tokio::test]
    async fn upgrade_retry_uses_rotated_credentials_and_preserves_lease_compatibility() {
        use super::super::{continuation, websocket};
        use tokio_tungstenite::tungstenite::handshake::server::Request;

        let _registry = continuation::lock_continuation_registry_for_async_tests().await;
        let _pool = websocket::lock_codex_websocket_pool_for_tests().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{}/responses",
            listener.local_addr().unwrap()
        )));
        let body = buffered_test_request();
        let ctx = http_test_context();
        let owner = ContinuationOwner::Main("rotated-upgrade-fixture".into());
        let reserve = || continuation::reserve_owner_request(Some(&owner), &body, false, true);
        let mut first = client
            .stream_codex_websocket_events_for_owner(&body, &ctx, Some(&reserve()))
            .await
            .unwrap();
        let (mut upgrade, _) = listener.accept().await.unwrap();
        let request = read_http_request(&mut upgrade).await;
        assert!(String::from_utf8_lossy(&request).contains("authorization: Bearer test\r\n"));
        client.auth_manager().set_test_auth(StoredAuth {
            access: "rotated-fixture".into(),
            ..http_test_auth()
        });
        upgrade
            .write_all(b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
            .await
            .unwrap();
        drop(upgrade);
        let (socket, _) = tokio::time::timeout(Duration::from_secs(8), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut ws = tokio_tungstenite::accept_hdr_async(socket, |request: &Request, response| {
            assert_eq!(
                request.headers()[http::header::AUTHORIZATION],
                "Bearer rotated-fixture"
            );
            assert_eq!(request.headers()["chatgpt-account-id"], "acct");
            Ok(response)
        })
        .await
        .unwrap();
        next_websocket_json(&mut ws).await;
        send_completed_websocket_response(&mut ws, "rotation-first").await;
        assert_eq!(
            first.recv().await.unwrap().unwrap()["response"]["id"],
            "rotation-first"
        );
        let first_socket = first
            .socket_id()
            .expect("successful retry publishes a socket");
        first.accept_terminal();
        drop(first);

        let mut second = client
            .stream_codex_websocket_events_for_owner(&body, &ctx, Some(&reserve()))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                _ = listener.accept() => panic!("the rotated credentials should match the existing lease"),
                _ = next_websocket_json(&mut ws) => {},
            }
        }).await.unwrap();
        send_completed_websocket_response(&mut ws, "rotation-reused").await;
        assert_eq!(
            second.recv().await.unwrap().unwrap()["response"]["id"],
            "rotation-reused"
        );
        assert_eq!(second.socket_id(), Some(first_socket));
    }

    #[tokio::test]
    async fn wave3b_buffered_ws_does_not_replay_semantically_committed_close() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = authenticated_http_test_client(format!("http://{addr}/responses"));
        let request = buffered_test_request();
        let ctx = http_test_context();
        let server = async {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            next_websocket_json(&mut ws).await;
            ws.send(tokio_tungstenite::tungstenite::Message::Text(
                r#"{"type":"response.output_text.delta","delta":"fixture"}"#.into(),
            ))
            .await
            .unwrap();
            ws.close(None).await.unwrap();
            let _ = listener.accept().await.unwrap();
            panic!("a missing terminal must not replay a response after semantic output");
        };
        let result = client.post_codex_with_transport(
            &request,
            &ctx,
            None,
            crate::config::CodexTransport::WebSocket,
        );
        let error = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::select! { result = result => result.err().unwrap(), () = server => unreachable!() }
        }).await.unwrap();
        assert_eq!(
            error.detail.as_deref(),
            Some(super::super::websocket::WEBSOCKET_MISSING_TERMINAL_DETAIL)
        );
    }

    async fn assert_buffered_ws_snapshot_eof(
        snapshot: serde_json::Value,
        expected_attempts: usize,
    ) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().display().to_string();
        let settings =
            crate::config::CodexRequestSettings::for_env(std::collections::HashMap::from([
                ("CCP_CONFIG_DIR".into(), path.clone()),
                ("XDG_STATE_HOME".into(), path),
            ]));
        let writer = crate::logging::writer::FixtureWriter::new();
        let _scope = writer.enter();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = settings
            .clone()
            .sync_scope(|| authenticated_http_test_client(format!("http://{addr}/responses")));
        let request = buffered_test_request();
        let ctx = http_test_context();
        let attempts = std::cell::Cell::new(0);
        let server = async {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                let request = next_websocket_json(&mut ws).await;
                assert_eq!(request["type"], "response.create");
                assert!(request.get("previous_response_id").is_none());
                attempts.set(attempts.get() + 1);
                match attempts.get() {
                    1 => {
                        ws.send(tokio_tungstenite::tungstenite::Message::Text(
                            snapshot.to_string(),
                        ))
                        .await
                        .unwrap();
                        // Drop the transport without a WebSocket close frame or terminal event.
                        drop(ws);
                    }
                    2 => send_completed_websocket_response(&mut ws, "fixture-retry").await,
                    _ => panic!("unexpected third WebSocket request"),
                }
            }
        };
        let request = client.post_codex_with_transport(
            &request,
            &ctx,
            None,
            crate::config::CodexTransport::WebSocket,
        );
        let result = settings
            .scope(tokio::time::timeout(Duration::from_secs(8), async {
                tokio::select! { result = request => result, () = server => unreachable!() }
            }))
            .await;
        writer.flush();
        let result = result.unwrap();
        assert_eq!(attempts.get(), expected_attempts, "snapshot: {snapshot}");
        if expected_attempts == 1 {
            let error = result.err().expect("missing terminal is still an error");
            assert_eq!(error.origin, CodexErrorOrigin::WebSocket);
            assert!(
                error
                    .message
                    .contains("Connection reset without closing handshake")
            );
        } else {
            assert!(result.is_ok(), "retry must receive a terminal response");
        }
    }

    #[tokio::test]
    async fn wave3b_buffered_ws_text_snapshot_prevents_replay_after_eof() {
        assert_buffered_ws_snapshot_eof(
            serde_json::json!({"type":"response.output_text.done", "output_index":0, "text":"fixture"}),
            1,
        )
        .await;
    }

    #[tokio::test]
    async fn wave3b_buffered_ws_item_text_snapshot_prevents_replay_after_eof() {
        assert_buffered_ws_snapshot_eof(
            serde_json::json!({"type":"response.output_item.done", "output_index":0,
                "item":{"type":"message", "content":[{"type":"output_text", "text":"fixture"}]}}),
            1,
        )
        .await;
    }

    #[tokio::test]
    async fn wave4b_buffered_ws_content_part_text_snapshot_prevents_replay_after_eof() {
        let snapshot = serde_json::json!({"type":"response.content_part.done", "output_index":0,
            "content_index":0, "part":{"type":"output_text", "text":"fixture"}});
        let body = format!(
            "data: {snapshot}\n\n{}",
            concat!(
                "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n",
            )
        );
        let message = super::super::translate::accumulate::accumulate_response(
            body.as_bytes(),
            "fixture-id",
            "gpt-5.5",
        )
        .unwrap();
        assert_eq!(message["content"][0]["text"], "fixture");
        assert_buffered_ws_snapshot_eof(snapshot, 1).await;
    }

    #[tokio::test]
    async fn wave3b_buffered_ws_unusable_text_snapshots_do_not_commit_output() {
        for snapshot in [
            serde_json::json!({"type":"response.output_text.done", "output_index":0, "text":""}),
            serde_json::json!({"type":"response.output_text.done", "output_index":0, "text":17}),
            serde_json::json!({"type":"response.output_text.done", "text":"fixture"}),
            serde_json::json!({"type":"response.output_item.done", "output_index":0,
                "item":{"type":"message", "content":[{"type":"other", "text":"fixture"}]}}),
            serde_json::json!({"type":"response.content_part.done", "output_index":0,
                "part":{"type":"output_text", "text":""}}),
            serde_json::json!({"type":"response.content_part.done", "output_index":0,
                "part":{"type":"output_text", "text":17}}),
            serde_json::json!({"type":"response.content_part.done",
                "part":{"type":"output_text", "text":"fixture"}}),
            serde_json::json!({"type":"response.content_part.done", "output_index":0,
                "part":{"type":"other", "text":"fixture"}}),
        ] {
            assert_buffered_ws_snapshot_eof(snapshot, 2).await;
        }
    }

    #[tokio::test]
    async fn wave3b_public_ws_and_auto_yield_created_before_next_frame() {
        for auto in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (release, barrier) = tokio::sync::oneshot::channel();
            let client = Arc::new(authenticated_http_test_client(format!(
                "http://{addr}/responses"
            )));
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                next_websocket_json(&mut ws).await;
                ws.send(tokio_tungstenite::tungstenite::Message::Text(
                    r#"{"type":"response.created","response":{"id":"fixture-created"}}"#.into(),
                ))
                .await
                .unwrap();
                barrier.await.unwrap();
                send_completed_websocket_response(&mut ws, "fixture-created").await;
            });
            let mut events = tokio::time::timeout(Duration::from_secs(8), async {
                let request = buffered_test_request();
                let ctx = http_test_context();
                let mut events = if auto {
                    client.stream_codex_auto_events(&request, &ctx, None).await
                } else {
                    client
                        .stream_codex_websocket_events(&request, &ctx, None)
                        .await
                }
                .unwrap();
                let created = events.recv().await.unwrap().unwrap();
                assert_eq!(created["type"], "response.created");
                assert_eq!(created["response"]["id"], "fixture-created");
                events
            })
            .await
            .expect("public streams must yield response.created before the barrier is released");
            release.send(()).unwrap();
            assert_eq!(
                events.recv().await.unwrap().unwrap()["type"],
                "response.completed"
            );
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn wave3b_truncated_http_failure_preserves_status_and_each_retry_after() {
        for live in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let client = Arc::new(authenticated_http_test_client(format!(
                "http://{addr}/responses"
            )));
            let request = buffered_test_request();
            let ctx = http_test_context();
            let attempts = std::sync::atomic::AtomicUsize::new(0);
            let server = async {
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    assert!(read_http_request(&mut socket).await.starts_with(b"POST "));
                    let attempt = attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let (status, retry_after) = match attempt {
                        0 => ("503 Service Unavailable", "0"),
                        1 => ("429 Too Many Requests", "3600"),
                        _ => panic!("a new POST must not ignore the updated Retry-After"),
                    };
                    socket.write_all(format!(
                        "HTTP/1.1 {status}\r\nretry-after: {retry_after}\r\ncontent-length: 100\r\nconnection: close\r\n\r\nfixture partial body"
                    ).as_bytes()).await.unwrap();
                }
            };
            let result = async {
                if live {
                    client
                        .stream_codex_http_events(&request, &ctx)
                        .await
                        .err()
                        .unwrap()
                } else {
                    client
                        .post_codex_with_transport(
                            &request,
                            &ctx,
                            None,
                            crate::config::CodexTransport::Http,
                        )
                        .await
                        .err()
                        .unwrap()
                }
            };
            let error = tokio::time::timeout(Duration::from_secs(8), async {
                tokio::select! { error = result => error, () = server => unreachable!() }
            })
            .await
            .unwrap();
            assert_eq!(error.status, 429);
            assert_eq!(error.retry_after.as_deref(), Some("3600"));
            assert_eq!(attempts.load(std::sync::atomic::Ordering::Relaxed), 2);
        }
    }

    async fn assert_http_rejection(
        live: bool,
        status: u16,
        retry_after: Option<&str>,
        body: &[u8],
        content_length: usize,
        expected: (u16, Option<&str>),
    ) -> CodexError {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )));
        let request = buffered_test_request();
        let ctx = http_test_context();
        let attempts = std::cell::Cell::new(0);
        let server = async {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                assert!(read_http_request(&mut socket).await.starts_with(b"POST "));
                attempts.set(attempts.get() + 1);
                assert_eq!(
                    attempts.get(),
                    1,
                    "rejection caused another POST (live={live})"
                );
                let retry_header = retry_after
                    .map(|value| format!("retry-after: {value}\r\n"))
                    .unwrap_or_default();
                let content_type = if body.starts_with(b"{") {
                    "application/json"
                } else {
                    "text/event-stream"
                };
                let mut reply = format!(
                    "HTTP/1.1 {status} Fixture rejection\r\n{retry_header}content-length: {content_length}\r\ncontent-type: {content_type}\r\nconnection: close\r\n\r\n"
                )
                .into_bytes();
                reply.extend_from_slice(body);
                socket.write_all(&reply).await.unwrap();
            }
        };
        let result = async {
            if live {
                client.stream_codex_http_events(&request, &ctx).await.err()
            } else {
                client
                    .post_codex_with_transport(
                        &request,
                        &ctx,
                        None,
                        crate::config::CodexTransport::Http,
                    )
                    .await
                    .err()
            }
        };
        let error = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::select! { error = result => error, () = server => unreachable!() }
        })
        .await
        .unwrap()
        .expect("non-success HTTP response must return one error");
        assert_eq!(attempts.get(), 1);
        assert_eq!(error.status, expected.0, "live={live}");
        assert_eq!(error.retry_after.as_deref(), expected.1, "live={live}");
        error
    }

    async fn assert_partial_http_error_preserves_rejection(live: bool, clean_eof: bool) {
        let caps: &[bool] = if clean_eof { &[false] } else { &[false, true] };
        for &capped in caps {
            let mut body =
                br#"data: {"type":"error","status":503,"retry_after_seconds":1}"#.to_vec();
            if capped {
                body.extend_from_slice(b"\n\n:");
                body.resize(MAX_HTTP_ERROR_BODY_BYTES + 1, b'x');
            }
            let length = body.len() + usize::from(!capped && !clean_eof);
            let retry_after = (!capped).then_some("0");
            assert_http_rejection(live, 403, retry_after, &body, length, (403, retry_after)).await;
        }
    }

    #[tokio::test]
    async fn wave4c_http_permanent_rejection_survives_trailing_comment() {
        let body = b"data: {\"type\":\"error\",\"error\":{\"code\":\"insufficient_quota\",\"message\":\"fixture rejection\"}}\n\n: closing comment";
        for live in [false, true] {
            let error =
                assert_http_rejection(live, 429, Some("0"), body, body.len(), (429, Some("0")))
                    .await;
            assert_eq!(error.detail.as_deref(), Some("fixture rejection"));
            assert!(error.usage_limit.is_none());
        }
    }

    #[tokio::test]
    async fn wave4c_http_discordant_terminal_does_not_override_or_retry_403() {
        for body in [
            b"data: {\"type\":\"error\",\"status\":503}\n\n".as_slice(),
            b"data: {\"type\":\"error\",\"status\":529,\"retry_after_seconds\":120}\n\n",
            b"data: {\"type\":\"error\",\"error\":{\"code\":\"overloaded_error\",\"retry_after_seconds\":120}}\n\n",
            b"data: {\"type\":\"error\",\"error\":{\"code\":\"usage_limit_reached\"}}\n\n",
            br#"{"error":{"code":"overloaded_error","message":"fixture overload"}}"#,
        ] {
            for live in [false, true] {
                for header in [None, Some("0")] {
                    let error =
                        assert_http_rejection(live, 403, header, body, body.len(), (403, header))
                            .await;
                    assert!(error.usage_limit.is_none());
                }
            }
        }
    }

    #[tokio::test]
    async fn wave3b_buffered_http_partial_error_preserves_rejection() {
        assert_partial_http_error_preserves_rejection(false, false).await;
    }

    #[tokio::test]
    async fn wave3b_live_http_partial_error_preserves_rejection() {
        assert_partial_http_error_preserves_rejection(true, false).await;
    }

    #[tokio::test]
    async fn wave4b_http_incomplete_error_frame_does_not_override_403_at_clean_eof() {
        for live in [false, true] {
            assert_partial_http_error_preserves_rejection(live, true).await;
        }
    }

    async fn assert_http_context_length_rejection(live: bool) {
        let body = b"data: {\"type\":\"response.failed\",\"error\":{\"code\":\"context_length_exceeded\",\"type\":\"invalid_request_error\",\"message\":\"fixture context limit\"}}\n\n";
        let incomplete = &body[..body.len() - 1];
        assert_http_rejection(live, 400, None, incomplete, incomplete.len(), (400, None)).await;
        let mut with_comment = body.to_vec();
        with_comment.extend_from_slice(b": closing comment\n");
        for complete in [body.as_slice(), with_comment.as_slice()] {
            let error =
                assert_http_rejection(live, 400, None, complete, complete.len(), (413, None)).await;
            assert_eq!(
                super::super::events::client_error_type(error.status),
                "request_too_large"
            );
            assert_eq!(error.detail.as_deref(), Some("fixture context limit"));
        }
    }

    #[tokio::test]
    async fn http_rejection_authority_buffered_context_length() {
        assert_http_context_length_rejection(false).await;
    }

    #[tokio::test]
    async fn http_rejection_authority_live_context_length() {
        assert_http_context_length_rejection(true).await;
    }

    async fn assert_http_overload_retry_after(live: bool) {
        for body in [
            b"data: {\"type\":\"response.failed\",\"error\":{\"code\":\"overloaded_error\",\"message\":\"fixture overload\",\"retry_after_seconds\":120}}\n\n".as_slice(),
            b"data: {\"type\":\"response.failed\",\"status\":529,\"error\":{\"code\":\"overloaded_error\",\"message\":\"fixture overload\",\"retry_after_seconds\":120}}\n\n",
            b"data: {\"type\":\"response.failed\",\"status\":529,\"error\":{\"code\":\"overloaded_error\",\"message\":\"fixture overload\",\"retry_after_seconds\":120}}\n\n: closing comment\n",
            b"data: {\"type\":\"error\",\"status\":529,\"detail\":\"fixture overload\",\"retry_after_seconds\":120}\n\n",
        ] {
            for (header, expected) in [(None, "120"), (Some("180"), "180")] {
                let error =
                    assert_http_rejection(live, 503, header, body, body.len(), (503, Some(expected)))
                        .await;
                assert_eq!(error.detail.as_deref(), Some("fixture overload"));
                assert!(compute_backoff_delay(0, error.retry_after.as_deref()).exceeds_budget);
            }
        }
    }

    #[tokio::test]
    async fn http_rejection_authority_buffered_overload_retry_after() {
        assert_http_overload_retry_after(false).await;
    }

    #[tokio::test]
    async fn http_rejection_authority_live_overload_retry_after() {
        assert_http_overload_retry_after(true).await;
    }

    #[tokio::test]
    async fn wave3b_permanent_http_terminal_survives_truncated_success_body() {
        for live in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let client = Arc::new(authenticated_http_test_client(format!(
                "http://{addr}/responses"
            )));
            let request = buffered_test_request();
            let ctx = http_test_context();
            let server = async {
                let (mut socket, _) = listener.accept().await.unwrap();
                assert!(read_http_request(&mut socket).await.starts_with(b"POST "));
                let body = b"data: {\"type\":\"response.failed\",\"error\":{\"code\":\"invalid_request_error\",\"message\":\"fixture rejection\"}}\n\n";
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n",
                    body.len() + 10
                );
                socket.write_all(head.as_bytes()).await.unwrap();
                socket.write_all(body).await.unwrap();
                drop(socket);
                let _ = listener.accept().await.unwrap();
                panic!("a classified permanent terminal must not trigger an extra POST");
            };
            let result = async {
                if live {
                    let mut events = client
                        .stream_codex_http_events(&request, &ctx)
                        .await
                        .unwrap();
                    assert_eq!(events.recv().await.unwrap().unwrap()["type"], "keepalive");
                    match events.recv().await.unwrap() {
                        Ok(payload) => codex_event_failure_error(
                            super::super::events::classify_event_failure(&payload).unwrap(),
                        ),
                        Err(error) => error,
                    }
                } else {
                    client
                        .post_codex_with_transport(
                            &request,
                            &ctx,
                            None,
                            crate::config::CodexTransport::Http,
                        )
                        .await
                        .err()
                        .unwrap()
                }
            };
            let error = tokio::time::timeout(Duration::from_secs(8), async {
                tokio::select! { error = result => error, () = server => unreachable!() }
            })
            .await
            .unwrap();
            assert_eq!(error.status, 400);
            assert_eq!(error.detail.as_deref(), Some("fixture rejection"));
        }
    }

    #[tokio::test]
    async fn websocket_proxy_connect_401_stops_without_refresh_or_fallback() {
        use crate::config::CodexTransport;

        for transport in [CodexTransport::WebSocket, CodexTransport::Auto] {
            for live in [false, true] {
                let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let issuer = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let authority = origin.local_addr().unwrap();
                let routes = ProxyEnvironment {
                    https_proxy: Some(format!("http://{}", proxy.local_addr().unwrap())),
                    ..ProxyEnvironment::default()
                };
                let mut client = http_test_client(format!("https://{authority}/responses"), 1_000);
                client.client = routes.apply(reqwest::Client::builder()).build().unwrap();
                let mut proxy_config = routes.websocket_proxy_config();
                proxy_config.use_isolated_connect_gate();
                client.websocket_proxy_config = Arc::new(proxy_config);
                client.auth_manager = Arc::new(CodexAuthManager::with_test_issuer(
                    file_store(),
                    format!("http://{}/token", issuer.local_addr().unwrap()),
                ));
                client.auth_manager.set_test_auth(StoredAuth {
                    refresh: "fixture-refresh".into(),
                    ..http_test_auth()
                });
                let client = Arc::new(client);
                let body = buffered_test_request();
                let ctx = http_test_context();
                let serve = async {
                    let (mut socket, _) = proxy.accept().await.unwrap();
                    let request = read_http_request(&mut socket).await;
                    assert!(
                        request.starts_with(format!("CONNECT {authority} HTTP/1.1\r\n").as_bytes())
                    );
                    socket
                        .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n")
                        .await
                        .unwrap();
                    drop(socket);
                    let _ = proxy.accept().await.unwrap();
                    panic!("a proxy refusal must not trigger another CONNECT");
                };
                let request = async {
                    if !live {
                        return client
                            .post_codex_with_transport(&body, &ctx, None, transport)
                            .await
                            .err()
                            .expect("CONNECT must fail");
                    }
                    let item = if transport == CodexTransport::Auto {
                        client
                            .stream_codex_auto_events(&body, &ctx, None)
                            .await
                            .unwrap()
                            .recv()
                            .await
                    } else {
                        client
                            .stream_codex_websocket_events(&body, &ctx, None)
                            .await
                            .unwrap()
                            .recv()
                            .await
                    };
                    item.unwrap().unwrap_err()
                };
                let error = tokio::time::timeout(Duration::from_secs(5), async {
                    tokio::select! {
                        biased;
                        _ = issuer.accept() => panic!("CONNECT 401 must not refresh OAuth: {transport:?}, live={live}"),
                        _ = origin.accept() => panic!("CONNECT 401 must not fall back or connect directly"),
                        () = serve => unreachable!(),
                        error = request => error,
                    }
                }).await.unwrap();
                assert_eq!(error.status, 401);
                assert_eq!(
                    error.detail.as_deref(),
                    Some(super::super::websocket::WEBSOCKET_PROXY_TUNNEL_REJECTED_DETAIL)
                );
            }
        }
    }

    #[tokio::test]
    async fn wave3b_auto_upgrade_401_leaves_same_auth_http_available() {
        for live in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let client = Arc::new(authenticated_http_test_client(format!(
                "http://{addr}/responses"
            )));
            let server = tokio::spawn(async move {
                for (method, response) in [
                    ("GET", "HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_string()),
                    ("POST", {
                        let body = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"fixture-http\"}}\n\n";
                        format!("HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len())
                    }),
                ] {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let request = read_http_request(&mut socket).await;
                    let request = String::from_utf8_lossy(&request);
                    assert!(request.starts_with(&format!("{method} ")));
                    assert!(request.contains("authorization: Bearer test"));
                    socket.write_all(response.as_bytes()).await.unwrap();
                }
            });
            let request = buffered_test_request();
            let ctx = http_test_context();
            tokio::time::timeout(Duration::from_secs(8), async {
                if live {
                    let mut events = client
                        .stream_codex_auto_events(&request, &ctx, None)
                        .await
                        .unwrap();
                    assert_eq!(events.recv().await.unwrap().unwrap()["type"], "keepalive");
                    assert_eq!(
                        events.recv().await.unwrap().unwrap()["response"]["id"],
                        "fixture-http"
                    );
                } else {
                    let response = client
                        .post_codex_with_transport(
                            &request,
                            &ctx,
                            None,
                            crate::config::CodexTransport::Auto,
                        )
                        .await
                        .unwrap();
                    assert_eq!(response.transport, ActualTransport::Http);
                }
                server.await.unwrap();
            })
            .await
            .unwrap();
        }
    }

    const BUFFERED_HTTP_TEST_SUCCESS: &[u8] = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"fixture answer\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n",
    )
    .as_bytes();

    #[tokio::test]
    async fn buffered_http_retries_retryable_status() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for attempt in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 16 * 1024];
                assert!(stream.read(&mut request).await.unwrap() > 0);
                let (status, body): (&str, &[u8]) = if attempt == 0 {
                    ("503 Service Unavailable", b"retry")
                } else {
                    ("200 OK", BUFFERED_HTTP_TEST_SUCCESS)
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\ncontent-length: {}\r\nretry-after: 0\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.write_all(body).await.unwrap();
            }
        });

        let response = authenticated_http_test_client(format!("http://{addr}/responses"))
            .post_codex_with_transport(
                &buffered_test_request(),
                &http_test_context(),
                None,
                crate::config::CodexTransport::Http,
            )
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, BUFFERED_HTTP_TEST_SUCCESS);
    }

    fn standalone_search_test_request() -> SearchRequest {
        super::super::search::SearchRequest {
            id: "session".to_string(),
            model: "gpt-5.6-luna".to_string(),
            reasoning: None,
            input: None,
            commands: super::super::search::SearchCommands {
                search_query: vec![super::super::search::SearchQuery {
                    q: "find Codex".to_string(),
                }],
            },
            settings: super::super::search::SearchSettings {
                filters: None,
                allowed_callers: vec!["direct"],
                external_web_access: true,
            },
            max_output_tokens: 2_500,
        }
    }

    #[tokio::test]
    async fn standalone_search_posts_json_with_body_id_to_alpha_endpoint() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut captured = Vec::new();
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = read_http_request(&mut stream).await;
                let header_end = request
                    .windows(4)
                    .position(|part| part == b"\r\n\r\n")
                    .unwrap();
                let headers = String::from_utf8_lossy(&request[..header_end]);
                assert!(headers.starts_with("POST /alpha/search HTTP/1.1"));
                assert!(
                    headers
                        .to_ascii_lowercase()
                        .contains("accept: application/json")
                );
                assert!(headers.contains("authorization: Bearer test"));
                let wire_ids = [
                    "session_id",
                    "session-id",
                    "x-client-request-id",
                    "x-codex-window-id",
                ]
                .map(|name| {
                    headers.lines().find_map(|line| {
                        let (key, value) = line.split_once(": ")?;
                        key.eq_ignore_ascii_case(name).then(|| value.to_owned())
                    })
                });
                let body: serde_json::Value =
                    serde_json::from_slice(&request[header_end + 4..]).unwrap();
                assert_eq!(body["id"], "session");
                assert_eq!(body["model"], "gpt-5.6-luna");
                assert!(body.get("reasoning").is_none());
                assert_eq!(body["commands"]["search_query"][0]["q"], "find Codex");

                let response = serde_json::to_vec(&serde_json::json!({
                    "encrypted_output": "opaque",
                    "output": "search output",
                    "results": [{
                        "type": "text_result",
                        "ref_id": "turn0search0",
                        "url": "https://example.com",
                        "title": "Example"
                    }]
                }))
                .unwrap();
                let response_headers = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    response.len()
                );
                stream.write_all(response_headers.as_bytes()).await.unwrap();
                stream.write_all(&response).await.unwrap();
                captured.push(wire_ids);
            }
            captured
        });

        let client = authenticated_http_test_client(format!("http://{addr}/responses"));
        let request = standalone_search_test_request();
        for context_id in [Some("legacy-context"), None] {
            let mut ctx = http_test_context();
            ctx.session_id = context_id.map(str::to_owned);
            let response = client.post_search(&request, &ctx).await.unwrap();
            assert_eq!(response.output, "search output");
            assert_eq!(response.results.unwrap().len(), 1);
        }
        let captured = server.await.unwrap();
        let expected = ["session", "session", "session", "session:0"].map(|id| Some(id.to_owned()));
        assert_eq!(captured, [expected.clone(), expected]);
    }

    #[tokio::test]
    async fn standalone_search_retry_stays_with_its_original_login() {
        use super::super::auth::token_store::CodexTokenStore;
        use crate::auth::{KeychainFileAuthStore, SystemKeychain};
        use tokio::sync::oneshot;

        for account in [None, Some("other-account"), Some("acct")] {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join("auth.json").to_string_lossy().into_owned();
            let profile = || {
                CodexTokenStore::new(KeychainFileAuthStore::new(
                    path.clone(),
                    path.clone(),
                    "fixture-service",
                    "fixture-account",
                    false,
                    SystemKeychain,
                ))
            };
            let original = http_test_auth();
            profile().save_auth(original.clone()).unwrap();
            let rotated = account == original.account_id.as_deref();
            let replacement = StoredAuth {
                access: "fixture-replacement".into(),
                account_id: Some(account.unwrap_or("new-account").into()),
                ..original
            };
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mut client = http_test_client(format!("http://{addr}/responses"), 1_000);
            client.header_timeout_ms = 1_000;
            client.auth_manager = Arc::new(CodexAuthManager::new(profile()));
            let (arrived, first_post) = oneshot::channel();
            let (resume, profile_changed) = oneshot::channel();
            let posts = std::cell::Cell::new(0);
            let server = async {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = read_http_request(&mut socket).await;
                assert!(request.starts_with(b"POST /alpha/search HTTP/1.1\r\n"));
                assert!(
                    String::from_utf8_lossy(&request).contains("authorization: Bearer test\r\n")
                );
                posts.set(1);
                socket.write_all(b"HTTP/1.1 503 Service Unavailable\r\nretry-after: 0\r\ncontent-length: 1\r\nconnection: close\r\n\r\n").await.unwrap();
                arrived.send(()).unwrap();
                profile_changed.await.unwrap();
                socket.write_all(b" ").await.unwrap();
                drop(socket);
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let request = read_http_request(&mut socket).await;
                    posts.set(posts.get() + 1);
                    assert!(request.starts_with(b"POST /alpha/search HTTP/1.1\r\n"));
                    let request = String::from_utf8_lossy(&request);
                    assert!(request.contains("authorization: Bearer fixture-replacement\r\n"));
                    assert!(request.contains(if rotated && posts.get() == 2 {
                        "session_id: session\r\n"
                    } else {
                        "session_id: independent-search\r\n"
                    }));
                    let response = r#"{"output":"fixture result"}"#;
                    socket.write_all(format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}", response.len()
                    ).as_bytes()).await.unwrap();
                }
            };
            let request = standalone_search_test_request();
            let ctx = http_test_context();
            let work = async {
                let change_profile = async {
                    first_post.await.unwrap();
                    if account.is_none() {
                        profile().clear_auth().unwrap();
                    } else {
                        profile().save_auth(replacement.clone()).unwrap();
                    }
                    resume.send(()).unwrap();
                };
                let (result, ()) = tokio::join!(client.post_search(&request, &ctx), change_profile);
                if rotated {
                    assert_eq!(result.unwrap().output, "fixture result");
                } else {
                    assert!(
                        matches!(result, Err(error) if error.status == 401 && error.origin == CodexErrorOrigin::Auth)
                    );
                }
                assert_eq!(posts.get(), 1 + usize::from(rotated));
                if account.is_none() {
                    profile().save_auth(replacement).unwrap();
                }
                let mut independent = request.clone();
                independent.id = "independent-search".into();
                assert_eq!(
                    client.post_search(&independent, &ctx).await.unwrap().output,
                    "fixture result"
                );
                assert_eq!(posts.get(), 2 + usize::from(rotated));
            };
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::select! { () = work => {}, () = server => unreachable!() }
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn standalone_search_rejection_head_survives_truncated_body() {
        let partial = r#"{"error":{"message":"partial-fixture-text""#;
        let complete = r#"{"error":{"type":"usage_limit_reached","message":"Fixture quota limit","resets_at":4102444800}}"#;
        let reset = 4_102_444_800;
        let future_date = httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(120));
        let sse = concat!(
            "data: {\"type\":\"error\",\"status\":429,\"message\":\"Fixture rate limit\"}\n\n",
            "data: {\"type\":\"error\",\"message\":\"partial-fixture-text",
        );
        for (content_type, body, expected, quota, retry_after) in [
            (
                "application/json",
                partial,
                "Upstream Codex request failed with status 429",
                false,
                "120",
            ),
            (
                "application/json",
                partial,
                "Upstream Codex request failed with status 429",
                false,
                future_date.as_str(),
            ),
            (
                "application/json",
                complete,
                "Fixture quota limit",
                true,
                "120",
            ),
            ("text/event-stream", sse, "Fixture rate limit", false, "120"),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let client = authenticated_http_test_client(format!("http://{addr}/responses"));
            let root = tempfile::tempdir().unwrap();
            let writer = crate::logging::writer::FixtureWriter::new();
            let _scope = writer.enter();
            let mut ctx = http_test_context();
            ctx.traffic = Some(Arc::new(crate::traffic::test_capture(
                root.path().to_path_buf(),
            )));
            let posts = std::cell::Cell::new(0);
            let server = async {
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let request = read_http_request(&mut socket).await;
                    assert!(request.starts_with(b"POST /alpha/search HTTP/1.1\r\n"));
                    posts.set(posts.get() + 1);
                    assert_eq!(posts.get(), 1, "over-budget Retry-After must stop replay");
                    socket.write_all(format!(
                        "HTTP/1.1 429 Too Many Requests\r\ncontent-type: {content_type}\r\nset-cookie: fixture-private-cookie\r\nretry-after: {retry_after}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len() + 50
                    ).as_bytes()).await.unwrap();
                }
            };
            let request = standalone_search_test_request();
            let error = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::select! {
                    result = client.post_search(&request, &ctx) => result.unwrap_err(),
                    () = server => unreachable!(),
                }
            })
            .await
            .unwrap();
            assert_eq!(posts.get(), 1);
            assert_eq!(error.status, 429);
            assert_eq!(error.retry_after.as_deref(), Some(retry_after));
            assert_eq!(error.message, expected);
            let response = super::super::map_codex_error_to_response(&error);
            assert_eq!(response.status(), http::StatusCode::TOO_MANY_REQUESTS);
            if quota {
                let limit = error.usage_limit.as_ref().unwrap();
                assert_eq!(limit.message, expected);
                assert_eq!(limit.resets_at, Some(reset));
                assert_eq!(response.headers()["x-should-retry"], "false");
                assert_eq!(
                    response.headers()["anthropic-ratelimit-unified-reset"],
                    reset.to_string()
                );
                assert!(!response.headers().contains_key(http::header::RETRY_AFTER));
            } else {
                assert!(error.usage_limit.is_none());
                assert_eq!(response.headers()[http::header::RETRY_AFTER], retry_after);
            }
            writer.flush();
            let records: Vec<_> = std::fs::read_dir(root.path())
                .unwrap()
                .map(|record| std::fs::read_to_string(record.unwrap().path()).unwrap())
                .collect();
            assert!(
                records
                    .iter()
                    .any(|record| record.contains("\"status\": 429"))
            );
            assert!(
                records
                    .iter()
                    .all(|record| !record.contains("partial-fixture-text")
                        && !record.contains("Bearer test")
                        && !record.contains("fixture-private-cookie"))
            );
        }
    }

    #[tokio::test]
    async fn retry_evidence_search_uses_complete_json_and_sse_delays() {
        let date = httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(120));
        for (content_type, body) in [
            (
                "application/json",
                format!(r#"{{"error":{{"message":"fixture busy","retry_after":"{date}"}}}}"#),
            ),
            (
                "text/event-stream",
                "data: {\"type\":\"error\",\"status\":429,\"message\":\"fixture busy\",\"retry_after_seconds\":120}\n\n".to_owned(),
            ),
        ] {
            let undelimited = if content_type == "text/event-stream" {
                body.trim_end_matches('\n')
            } else {
                &body[..body.len() - 1]
            };
            for (retry_after, first_body, expected_posts) in [
                (None, body.as_str(), 1),
                (Some("0"), body.as_str(), 2),
                (None, undelimited, 2),
            ] {
                let (result, posts) = retry_evidence_search_fixture(
                    "429 Too Many Requests", content_type, first_body, retry_after, false,
                ).await;
                assert_eq!(posts, expected_posts, "{content_type}");
                if expected_posts == 2 {
                    assert_eq!(result.unwrap().output, "fixture success");
                } else {
                    let error = result.unwrap_err();
                    assert_eq!(error.status, 429);
                    assert_eq!(error.message, "fixture busy");
                    assert_eq!(error.retry_after.as_deref(), Some(if content_type == "text/event-stream" { "120" } else { &date }));
                }
            }
        }
    }

    #[tokio::test]
    async fn retry_evidence_search_uses_framed_delay_after_whitespace() {
        let date = httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(120));
        for (retry_after, expected_posts) in [
            (serde_json::json!(120), 1),
            (serde_json::json!(date), 1),
            (serde_json::json!(0), 2),
        ] {
            let body = format!(
                "data:  \t\r\n\r\ndata: {}\r\n\r\n",
                serde_json::json!({
                    "type": "error", "status": 429, "message": "fixture busy", "retry_after": retry_after
                })
            );
            for truncate in [false, true] {
                let (result, posts) = retry_evidence_search_fixture(
                    "429 Too Many Requests",
                    "text/event-stream",
                    &body,
                    None,
                    truncate,
                )
                .await;
                assert_eq!(posts, expected_posts, "{result:?}; truncate={truncate}");
                if expected_posts == 1 {
                    let error = result.unwrap_err();
                    assert_eq!(error.status, 429);
                    assert_eq!(error.message, "fixture busy");
                    assert_eq!(
                        error.retry_after.unwrap(),
                        retry_after
                            .as_str()
                            .map_or_else(|| retry_after.to_string(), str::to_owned)
                    );
                } else {
                    assert_eq!(result.unwrap().output, "fixture success");
                }
            }
        }
    }

    #[tokio::test]
    async fn retry_evidence_search_200_requires_framed_failure() {
        let failure = "data: {\"type\":\"error\",\"status\":429,\"message\":\"fixture busy\",\"retry_after\":0}\n";
        let (result, posts) =
            retry_evidence_search_fixture("200 OK", "text/event-stream", failure, None, false)
                .await;
        assert_eq!(posts, 1, "{result:?}");
        let error = result.unwrap_err();
        assert_eq!(error.status, 502);
        assert_eq!(error.message, "Failed to decode Codex search response");
        let complete = format!("{failure}\n");
        let (result, posts) =
            retry_evidence_search_fixture("200 OK", "text/event-stream", &complete, None, false)
                .await;
        assert_eq!(posts, 2);
        assert_eq!(result.unwrap().output, "fixture success");
    }

    async fn retry_evidence_search_fixture(
        status: &str,
        content_type: &str,
        body: &str,
        retry_after: Option<&str>,
        truncate: bool,
    ) -> (Result<SearchResponse, CodexError>, usize) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = authenticated_http_test_client(format!("http://{addr}/responses"));
        let posts = std::cell::Cell::new(0);
        let server = async {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                assert!(
                    read_http_request(&mut socket)
                        .await
                        .starts_with(b"POST /alpha/search HTTP/1.1\r\n")
                );
                posts.set(posts.get() + 1);
                let first = posts.get() == 1;
                let (status, content_type, response) = if first {
                    (status, content_type, body)
                } else {
                    (
                        "200 OK",
                        "application/json",
                        r#"{"output":"fixture success"}"#,
                    )
                };
                let delay_header = retry_after
                    .filter(|_| first)
                    .map_or(String::new(), |delay| format!("retry-after: {delay}\r\n"));
                let length = response.len() + usize::from(first && truncate);
                socket.write_all(format!(
                    "HTTP/1.1 {status}\r\ncontent-type: {content_type}\r\n{delay_header}content-length: {length}\r\nconnection: close\r\n\r\n{response}"
                ).as_bytes()).await.unwrap();
            }
        };
        let request = standalone_search_test_request();
        let ctx = http_test_context();
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = client.post_search(&request, &ctx) => result,
                () = server => unreachable!(),
            }
        })
        .await
        .unwrap();
        (result, posts.get())
    }

    #[tokio::test]
    async fn standalone_search_retries_truncated_429_within_budget() {
        for date in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let client = authenticated_http_test_client(format!("http://{addr}/responses"));
            let server = async {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = read_http_request(&mut socket).await;
                assert!(request.starts_with(b"POST /alpha/search HTTP/1.1\r\n"));
                let retry_after = if date {
                    httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(3))
                } else {
                    "0".to_owned()
                };
                socket.write_all(format!(
                    "HTTP/1.1 429 Too Many Requests\r\nretry-after: {retry_after}\r\ncontent-length: 20\r\nconnection: close\r\n\r\n{{"
                ).as_bytes()).await.unwrap();
                drop(socket);

                let (mut socket, _) = listener.accept().await.unwrap();
                if date {
                    let deadline = httpdate::parse_http_date(&retry_after).unwrap();
                    assert!(
                        SystemTime::now() >= deadline,
                        "Search retried before Retry-After"
                    );
                }
                assert_eq!(read_http_request(&mut socket).await, request);
                let response = r#"{"output":"fixture result"}"#;
                socket.write_all(format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}", response.len()
                ).as_bytes()).await.unwrap();
            };
            let request = standalone_search_test_request();
            let ctx = http_test_context();
            let (response, ()) = tokio::time::timeout(Duration::from_secs(8), async {
                tokio::join!(client.post_search(&request, &ctx), server)
            })
            .await
            .unwrap();
            assert_eq!(response.unwrap().output, "fixture result");
        }
    }

    #[tokio::test]
    async fn live_auto_ordinary_upgrade_failure_cannot_switch_login() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = http_test_client(
            format!("http://{}/responses", listener.local_addr().unwrap()),
            1000,
        );
        client.header_timeout_ms = 1_000;
        let client = Arc::new(client);
        client.auth_manager().set_test_auth(http_test_auth());
        let manager = Arc::clone(&client.auth_manager);
        let server = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut socket).await;
            assert!(
                String::from_utf8_lossy(&request)
                    .to_ascii_lowercase()
                    .contains("upgrade: websocket")
            );
            manager.set_test_auth(StoredAuth {
                account_id: Some("next-profile".into()),
                ..http_test_auth()
            });
            socket
                .write_all(
                    b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            drop(socket);
            let (mut socket, _) = listener.accept().await.unwrap();
            read_http_request(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await
                .unwrap();
        };
        let body = buffered_test_request();
        let ctx = http_test_context();
        let result = tokio::select! {
            result = client.stream_codex_auto_events(&body, &ctx, None) => result,
            () = server => panic!("a fallback request crossed the login boundary"),
        };
        assert!(matches!(result, Err(error) if error.origin == CodexErrorOrigin::Auth));
    }

    #[tokio::test]
    async fn account_boundary_linked_native_request_uses_messages_login() {
        for same_account in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = http_test_client(
                format!("http://{}/responses", listener.local_addr().unwrap()),
                1_000,
            );
            let original = http_test_auth();
            base.auth_manager().set_test_auth(original.clone());
            let messages = base.for_messages(false);
            let body = buffered_test_request();
            let ctx = http_test_context();
            let first = async {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = read_http_request(&mut socket).await;
                assert!(String::from_utf8_lossy(&request).contains("authorization: Bearer test"));
                let event = "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}\n\n";
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{event}",
                    event.len(),
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            };
            let (response, ()) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(
                    messages.post_codex_with_transport(
                        &body,
                        &ctx,
                        None,
                        crate::config::CodexTransport::Http
                    ),
                    first,
                )
            })
            .await
            .unwrap();
            assert_eq!(response.unwrap().status, 200);
            base.auth_manager().set_test_auth(StoredAuth {
                access: "updated-test".into(),
                account_id: if same_account {
                    original.account_id
                } else {
                    Some("other".into())
                },
                ..original
            });

            // Exercise the same native transport used by the linked review, without
            // generating any tool calls, review prompts, or approval decisions.
            let native =
                serde_json::json!({"model": "gpt-5.4", "input": "fixture", "stream": true});
            let post = messages.post_native_responses(&native, &ctx, true, true);
            if same_account {
                let reply = async {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let request = read_http_request(&mut socket).await;
                    assert!(
                        String::from_utf8_lossy(&request)
                            .contains("authorization: Bearer updated-test")
                    );
                    socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                };
                let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
                    tokio::join!(post, reply)
                })
                .await
                .unwrap();
                assert!(result.unwrap().status().is_success());
            } else {
                let result = tokio::select! {
                    result = post => result,
                    connection = listener.accept() => { connection.unwrap(); panic!("a linked request must stay with the Messages login"); }
                };
                assert!(matches!(result, Err(error) if error.origin == CodexErrorOrigin::Auth));
            }
        }
    }

    #[tokio::test]
    async fn buffered_empty_completion_retry_cannot_switch_login() {
        for account_id in [Some("original-profile".into()), None] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = Arc::new(http_test_client(
                format!("http://{}/responses", listener.local_addr().unwrap()),
                1_000,
            ));
            let original = StoredAuth {
                account_id,
                ..http_test_auth()
            };
            base.auth_manager().set_test_auth(original.clone());
            let body = buffered_test_request();
            let ctx = http_test_context();
            let client = base.for_messages(false);
            let server = async {
                let (mut socket, _) = listener.accept().await.unwrap();
                read_http_request(&mut socket).await;
                let body = "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}\n\n";
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            };
            let (first, ()) = tokio::join!(
                client.post_codex_with_transport(
                    &body,
                    &ctx,
                    None,
                    crate::config::CodexTransport::Http
                ),
                server
            );
            let first = first.unwrap();
            assert_eq!(first.status, 200);
            assert!(
                super::super::buffered_output_summary(&first.body, None, false)
                    .is_some_and(|summary| summary.empty)
            );
            base.auth_manager().set_test_auth(StoredAuth {
                access: "replacement-login".into(),
                account_id: original.account_id.map(|_| "other-profile".into()),
                ..http_test_auth()
            });
            let result = tokio::select! {
                result = client.post_codex_with_transport(&body, &ctx, None, crate::config::CodexTransport::Http) => result,
                socket = listener.accept() => { socket.unwrap(); panic!("buffered retry crossed the login boundary"); }
            };
            assert!(matches!(result, Err(error) if error.origin == CodexErrorOrigin::Auth));
            assert!(
                base.for_messages(false).get_request_auth().await.is_ok(),
                "a new Messages request must not inherit the previous binding"
            );
        }
    }

    #[tokio::test]
    async fn http_transport_retry_rechecks_the_login_before_resending() {
        for (stream, same_account) in [(false, false), (true, false), (true, true)] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut client = authenticated_http_test_client(format!(
                "http://{}/responses",
                listener.local_addr().unwrap()
            ));
            client.header_timeout_ms = 1_000;
            let client = Arc::new(client);
            let manager = Arc::clone(&client.auth_manager);
            let server = async {
                let (mut socket, _) = listener.accept().await.unwrap();
                read_http_request(&mut socket).await;
                manager.set_test_auth(StoredAuth {
                    access: "synthetic-rotation".into(),
                    account_id: if same_account {
                        http_test_auth().account_id
                    } else {
                        Some("other-account".into())
                    },
                    ..http_test_auth()
                });
                socket.write_all(b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await.unwrap();
                drop(socket);
                let (mut socket, _) = listener.accept().await.unwrap();
                assert!(
                    same_account,
                    "transport retry must stop when the login changes"
                );
                let request = read_http_request(&mut socket).await;
                assert!(
                    String::from_utf8_lossy(&request)
                        .contains("authorization: Bearer synthetic-rotation")
                );
                socket
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                    .await
                    .unwrap();
                std::future::pending::<()>().await;
            };
            let body = buffered_test_request();
            let ctx = http_test_context();
            let result = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::select! {
                    result = async {
                        if stream {
                            client.stream_codex_http_events(&body, &ctx).await.map(|_| ())
                        } else {
                            client.post_codex_with_transport(&body, &ctx, None, crate::config::CodexTransport::Http).await.map(|_| ())
                        }
                    } => result,
                    () = server => unreachable!(),
                }
            }).await.unwrap();
            if same_account {
                assert!(result.is_ok());
            } else {
                assert!(matches!(result, Err(error) if error.origin == CodexErrorOrigin::Auth));
            }
        }
    }

    #[tokio::test]
    async fn live_auto_fallback_after_auth_retry_does_not_switch_accounts() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = Arc::new(authenticated_http_test_client(format!(
            "http://{addr}/responses"
        )));
        let server_client = Arc::clone(&client);
        let server = tokio::spawn(async move {
            // A 401 after response.create still uses the WS authorization path.
            let (socket, _) = listener.accept().await.unwrap();
            let mut first = tokio_tungstenite::accept_async(socket).await.unwrap();
            next_websocket_json(&mut first).await;
            server_client.auth_manager().set_test_auth(StoredAuth {
                access: "same-account-rotation".into(),
                refresh: "synthetic-refresh".into(),
                ..http_test_auth()
            });
            first
                .send(tokio_tungstenite::tungstenite::Message::Text(
                    r#"{"type":"error","status":401,"message":"fixture unauthorized"}"#.into(),
                ))
                .await
                .unwrap();
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut socket).await;
            assert!(
                String::from_utf8_lossy(&request)
                    .contains("authorization: Bearer same-account-rotation")
            );
            server_client.auth_manager().set_test_auth(StoredAuth {
                access: "different-login".into(),
                account_id: Some("different-account".into()),
                ..http_test_auth()
            });
            socket
                .write_all(
                    b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await
                .unwrap();
        });
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            client.stream_codex_auto_events(
                &buffered_request_with_texts(&["fixture history"]),
                &http_test_context(),
                None,
            ),
        )
        .await
        .expect("the auth decision must not stall");
        server.abort();
        assert!(
            matches!(result, Err(error) if error.status == 401 && error.origin == CodexErrorOrigin::Auth)
        );
    }

    #[tokio::test]
    async fn auto_falls_back_to_http_after_statusful_websocket_handshake_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut websocket, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 16 * 1024];
            let read = websocket.read(&mut request).await.unwrap();
            assert!(read > 0);
            assert!(
                String::from_utf8_lossy(&request[..read])
                    .to_ascii_lowercase()
                    .contains("upgrade: websocket")
            );
            websocket
                .write_all(
                    b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 13\r\nconnection: close\r\n\r\npolicy denied",
                )
                .await
                .unwrap();
            drop(websocket);

            let (mut http, _) = listener.accept().await.unwrap();
            let read = http.read(&mut request).await.unwrap();
            assert!(read > 0);
            assert!(String::from_utf8_lossy(&request[..read]).starts_with("POST "));
            let body = BUFFERED_HTTP_TEST_SUCCESS;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            http.write_all(response.as_bytes()).await.unwrap();
            http.write_all(body).await.unwrap();
        });

        let response = authenticated_http_test_client(format!("http://{addr}/responses"))
            .post_codex_with_transport(
                &buffered_test_request(),
                &http_test_context(),
                None,
                crate::config::CodexTransport::Auto,
            )
            .await
            .unwrap();
        server.await.unwrap();

        assert_eq!(response.status, 200);
        assert_eq!(response.body, BUFFERED_HTTP_TEST_SUCCESS);
    }

    #[tokio::test]
    async fn over_budget_retry_after_stops_without_replay() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 16 * 1024];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            stream
                .write_all(
                    b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 4\r\nretry-after: 120\r\nconnection: close\r\n\r\nstop",
                )
                .await
                .unwrap();
        });

        let error = match authenticated_http_test_client(format!("http://{addr}/responses"))
            .post_codex_with_transport(
                &buffered_test_request(),
                &http_test_context(),
                None,
                crate::config::CodexTransport::Http,
            )
            .await
        {
            Ok(_) => panic!("over-budget Retry-After should propagate"),
            Err(error) => error,
        };
        server.await.unwrap();
        assert_eq!(error.status, 503);
        assert_eq!(error.retry_after.as_deref(), Some("120"));
    }

    #[test]
    fn buffered_capture_records_only_metadata_for_unparseable_sse() {
        let root = tempfile::tempdir().unwrap();
        let writer = crate::logging::writer::FixtureWriter::new();
        let _scope = writer.enter();
        let traffic = crate::traffic::test_capture(root.path().to_path_buf());
        let unparseable = r#"{"type":"fixture_partial""#;
        let body = format!(
            "event: fixture_incomplete\ndata: {unparseable}\n\n\
             event: response.output_item.done\ndata: {{\"type\":\"response.output_item.done\",\"item\":{{\"id\":\"fixture_item\",\"encrypted_content\":\"fixture-opaque\"}}}}\n\n"
        );
        write_upstream_response_capture(&traffic, 200, Duration::ZERO, &[], body.as_bytes());
        writer.flush();

        let mut events = Vec::new();
        let artifacts = std::fs::read_dir(root.path())
            .unwrap()
            .chain(std::fs::read_dir(root.path().join("events")).unwrap());
        for entry in artifacts {
            let path = entry.unwrap().path();
            if !path.is_file() {
                continue;
            }
            let record = std::fs::read_to_string(&path).unwrap();
            assert!(!record.contains("fixture_partial"), "{path:?}: {record}");
            assert!(!record.contains("fixture_incomplete"), "{path:?}: {record}");
            assert!(!record.contains("fixture-opaque"), "{path:?}: {record}");
            if path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .contains("040-upstream-event")
            {
                events.push(serde_json::from_str::<serde_json::Value>(&record).unwrap());
            }
        }
        assert_eq!(events.len(), 2);
        assert!(
            events.contains(&serde_json::json!({"unparseable":true,"dataBytes":unparseable.len()}))
        );
        assert!(events.contains(&serde_json::json!({
            "_sse_event":"response.output_item.done",
            "type":"response.output_item.done",
            "item":{"id":"fixture_item","encrypted_content":"[redacted len=14]"}
        })));
    }

    #[tokio::test]
    async fn retry_review_buffered_observer_error_keeps_safe_diagnostics() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            assert!(read_http_request(&mut stream).await.starts_with(b"POST "));
            let mut body = concat!(
                "data: {fixture-malformed-body\r\n\n",
                "data: {\"type\":\"response.failed\",\"error\":{\"code\":\"overloaded_error\"}}\n",
                ": ",
            )
            .as_bytes()
            .to_vec();
            body.resize(body.len() + MAX_HTTP_SSE_FRAME_BYTES, b'x');
            body.extend_from_slice(
                concat!(
                    "\r\nfixture-field: ignored\r\n\n",
                    "data: {\"type\":\"response.failed\",\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"fixture diagnostic only\",\"refresh_token\":\"fixture-redacted-value\"}}\n\r\n",
                )
                .as_bytes(),
            );
            let head = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
        });

        let root = tempfile::tempdir().unwrap();
        let writer = crate::logging::writer::FixtureWriter::new();
        let _scope = writer.enter();
        let mut ctx = http_test_context();
        ctx.traffic = Some(Arc::new(crate::traffic::test_capture(
            root.path().to_path_buf(),
        )));
        let error = authenticated_http_test_client(format!("http://{addr}/responses"))
            .post_codex_with_transport(
                &buffered_test_request(),
                &ctx,
                None,
                crate::config::CodexTransport::Http,
            )
            .await
            .err()
            .expect("a diagnostic-only failure cannot override a protocol error");
        server.await.unwrap();
        assert_eq!(error.origin, CodexErrorOrigin::HttpProtocol);
        assert_eq!(error.status, 0);
        assert_eq!(error.retry_after, None);
        assert!(error.message.contains("before a complete terminal"));

        writer.flush();
        let mut diagnostic = None;
        for entry in std::fs::read_dir(root.path())
            .unwrap()
            .chain(std::fs::read_dir(root.path().join("events")).unwrap())
        {
            let path = entry.unwrap().path();
            if !path.is_file() {
                continue;
            }
            let record = std::fs::read_to_string(&path).unwrap();
            assert!(!record.contains("fixture-malformed-body"), "{path:?}");
            assert!(!record.contains("fixture-redacted-value"), "{path:?}");
            if path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .contains("060-codex-event-error")
            {
                assert!(!record.contains("fixture diagnostic only"));
                let record = serde_json::from_str::<serde_json::Value>(&record).unwrap();
                assert_ne!(
                    record["upstream_code"], "overloaded_error",
                    "an oversized SSE frame must not be captured as 060"
                );
                assert!(diagnostic.replace(record).is_none());
            }
        }
        let diagnostic = diagnostic.expect("structured failure capture is independent of evidence");
        assert_eq!(diagnostic["source"], "buffered_http");
        assert_eq!(diagnostic["phase"], "event_failure");
        assert_eq!(diagnostic["upstream_code"], "context_length_exceeded");
        assert_eq!(diagnostic["client_status"], 413);
        assert_eq!(diagnostic["local_request_id"], ctx.req_id);
    }

    #[tokio::test]
    async fn buffered_http_rejects_non_retryable_error_status_before_sse_parsing() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 16 * 1024];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            let body = br#"{"error":{"code":"model_not_found","param":"model","message":"Model not found gpt-test"},"request_id":"req_up","response":{"id":"resp_up"}}"#;
            let response = format!(
                "HTTP/1.1 404 Not Found\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
        });

        let capture_root = tempfile::TempDir::new().unwrap();
        let writer = crate::logging::writer::FixtureWriter::new();
        let _scope = writer.enter();
        let mut context = http_test_context();
        context.traffic = Some(Arc::new(crate::traffic::test_capture(
            capture_root.path().to_path_buf(),
        )));
        let result = authenticated_http_test_client(format!("http://{addr}/responses"))
            .post_codex_with_transport(
                &buffered_test_request(),
                &context,
                None,
                crate::config::CodexTransport::Http,
            )
            .await;
        server.await.unwrap();

        writer.flush();
        let diagnostic_path = std::fs::read_dir(capture_root.path())
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .contains("060-codex-event-error")
            })
            .expect("actual transport must retain provenance before public error mapping");
        let diagnostic: serde_json::Value =
            serde_json::from_slice(&std::fs::read(diagnostic_path).unwrap()).unwrap();
        assert_eq!(diagnostic["source"], "buffered_http");
        assert_eq!(diagnostic["upstream_code"], "model_not_found");
        assert_eq!(diagnostic["upstream_param"], "model");
        assert_eq!(diagnostic["upstream_status"], 404);
        assert_eq!(diagnostic["request_id"], "req_up");
        assert_eq!(diagnostic["response_id"], "resp_up");
        assert_eq!(diagnostic["local_request_id"], context.req_id);
        assert_eq!(diagnostic["semantic_committed"], false);
        assert!(diagnostic.get("message").is_none());

        let error = match result {
            Ok(_) => panic!("non-success HTTP status must not reach the SSE reducer"),
            Err(error) => error,
        };

        assert_eq!(error.status, 404);
        assert_eq!(error.detail.as_deref(), Some("Model not found gpt-test"));
        assert_eq!(error.origin, CodexErrorOrigin::BufferedHttp);
    }

    #[test]
    fn status_error_preserves_buffered_websocket_event_message() {
        let error = codex_status_error(CodexResponse {
            body: b"data: {\"type\":\"error\",\"error\":{\"status\":400,\"message\":\"bad request\"}}\n\n"
                .to_vec(),
            status: 400,
            headers: Vec::new(),
            transport: ActualTransport::WebSocket,
        });

        assert_eq!(error.status, 400);
        assert_eq!(error.detail.as_deref(), Some("bad request"));
        assert_eq!(error.origin, CodexErrorOrigin::BufferedWebSocket);
    }

    #[tokio::test]
    async fn active_http_body_can_exceed_header_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 4096];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            for chunk in [b"a".as_slice(), b"b", b"c"] {
                stream.write_all(b"1\r\n").await.unwrap();
                stream.write_all(chunk).await.unwrap();
                stream.write_all(b"\r\n").await.unwrap();
                tokio::time::sleep(Duration::from_millis(45)).await;
            }
            stream.write_all(b"0\r\n\r\n").await.unwrap();
        });

        let response = http_test_client(format!("http://{addr}/responses"), 80)
            .attempt_post_http(
                &http_test_auth(),
                "{}",
                &http_test_context(),
                false,
                &mut BufferedHttpEvidence::default(),
            )
            .await
            .expect("active body should not hit a whole-request timeout");
        server.await.unwrap();

        assert_eq!(response.body, b"abc");
    }

    #[tokio::test]
    async fn stalled_http_body_hits_idle_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 4096];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 1\r\n\r\n")
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        });

        let result = http_test_client(format!("http://{addr}/responses"), 30)
            .attempt_post_http(
                &http_test_auth(),
                "{}",
                &http_test_context(),
                false,
                &mut BufferedHttpEvidence::default(),
            )
            .await;
        server.await.unwrap();
        let error = result.err().expect("stalled body should time out");

        assert!(error.message.contains("next Codex response body chunk"));
        assert_eq!(error.detail.as_deref(), Some("http_response_body"));
    }

    #[tokio::test]
    async fn reset_http_body_returns_transport_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 4096];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\npartial")
                .await
                .unwrap();
        });

        let result = http_test_client(format!("http://{addr}/responses"), 100)
            .attempt_post_http(
                &http_test_auth(),
                "{}",
                &http_test_context(),
                false,
                &mut BufferedHttpEvidence::default(),
            )
            .await;
        server.await.unwrap();
        let error = result.err().expect("truncated body should fail");

        assert!(
            error
                .message
                .contains("Transport error reading Codex response body")
        );
        assert_eq!(error.detail.as_deref(), Some("http_response_body"));
    }

    #[test]
    fn codex_error_display() {
        let err = CodexError {
            status: 429,
            message: "Rate limited".to_string(),
            detail: Some("body".to_string()),
            retry_after: Some("5".to_string()),
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        };
        let display = format!("{err}");
        assert!(display.contains("429"));
        assert!(display.contains("Rate limited"));
    }

    #[test]
    fn header_timeout_is_not_retried_by_either_classifier() {
        let err = CodexError {
            status: 0,
            message: "Timed out waiting 300000ms for Codex response headers".to_string(),
            detail: Some(HTTP_RESPONSE_HEADERS_DETAIL.to_string()),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::Http,
        };

        assert!(!is_retryable_transport_error(&err));
        assert!(!retryable_http_stream_error(&err));
    }

    #[test]
    fn websocket_pre_request_502_is_retryable() {
        let err = CodexError {
            status: 502,
            message: "WebSocket connect error".to_string(),
            detail: Some("websocket_pre_request".to_string()),
            retry_after: Some("3".to_string()),
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocket,
        };

        assert!(is_retryable_transport_error(&err));
    }

    #[test]
    fn auto_fallback_requires_an_eligible_pre_send_failure() {
        for status in [0, 400, 401, 403, 407, 429, 502] {
            for origin in [
                CodexErrorOrigin::WebSocketHandshake,
                CodexErrorOrigin::WebSocket,
                CodexErrorOrigin::Auth,
                CodexErrorOrigin::Http,
            ] {
                let err = CodexError {
                    status,
                    message: "transport failure".to_string(),
                    detail: None,
                    retry_after: None,
                    usage_limit: None,
                    origin,
                };
                assert_eq!(
                    should_fallback_to_http(&err),
                    origin == CodexErrorOrigin::WebSocketHandshake && status != 407,
                    "status={status}, origin={origin:?}"
                );
            }
        }
    }

    #[test]
    fn proxy_tunnel_rejection_is_not_retried_or_used_for_http_fallback() {
        let err = CodexError {
            status: 0,
            message: "WebSocket proxy tunnel was rejected".to_string(),
            detail: Some(
                super::super::websocket::WEBSOCKET_PROXY_TUNNEL_REJECTED_DETAIL.to_string(),
            ),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocketHandshake,
        };

        assert!(!is_retryable_transport_error(&err));
        assert!(!should_fallback_to_http(&err));
    }

    #[test]
    fn websocket_pre_request_statusless_error_is_retryable() {
        let err = CodexError {
            status: 0,
            message: "WebSocket connect timeout after 15000ms".to_string(),
            detail: Some("websocket_pre_request".to_string()),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocket,
        };

        assert!(is_retryable_transport_error(&err));
    }

    #[test]
    fn websocket_pre_request_400_is_not_retryable() {
        let err = CodexError {
            status: 400,
            message: "WebSocket connect error".to_string(),
            detail: Some("websocket_pre_request".to_string()),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocket,
        };

        assert!(!is_retryable_transport_error(&err));
    }

    #[test]
    fn statusless_transport_error_matching_is_case_insensitive() {
        let err = CodexError {
            status: 0,
            message: "WebSocket protocol error: Connection reset without closing handshake"
                .to_string(),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocket,
        };

        assert!(is_retryable_transport_error(&err));
    }

    #[test]
    fn keepalive_failure_is_retryable_with_full_context() {
        let err = CodexError {
            status: 0,
            message: "WebSocket keepalive error: test write failed".to_string(),
            detail: Some(super::super::websocket::WEBSOCKET_KEEPALIVE_FAILURE_DETAIL.to_string()),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocket,
        };

        assert!(is_retryable_transport_error(&err));
        assert_eq!(
            append_recovery_cause(&err),
            Some(AppendRecoveryCause::LostTransport)
        );
    }

    #[test]
    fn statusless_broken_pipe_is_retryable() {
        let err = CodexError {
            status: 0,
            message: "WebSocket stream error: IO error: Broken pipe (os error 32)".to_string(),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocket,
        };

        assert!(is_retryable_transport_error(&err));
    }

    #[test]
    fn image_headers_reuse_oauth_without_responses_beta_headers() {
        let auth = StoredAuth {
            access: "tok".into(),
            refresh: String::new(),
            account_id: Some("acct".into()),
            expires: u64::MAX,
        };
        let headers = build_codex_image_headers(&auth, &http_test_context()).unwrap();

        assert_eq!(
            headers.get(http::header::AUTHORIZATION).unwrap(),
            "Bearer tok"
        );
        assert_eq!(headers.get("chatgpt-account-id").unwrap(), "acct");
        assert_eq!(
            headers.get(http::header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
        assert_eq!(
            headers.get(http::header::ACCEPT).unwrap(),
            "application/json"
        );
        assert!(headers.get("openai-beta").is_none());
        assert!(headers.get("x-codex-beta-features").is_none());
    }

    #[test]
    fn codex_headers_include_session_and_beta() {
        let auth = StoredAuth {
            access: "tok".into(),
            refresh: String::new(),
            account_id: Some("acct".into()),
            expires: u64::MAX,
        };
        let ctx = RequestContext {
            req_id: "r".into(),
            session_id: Some("s".into()),
            session_seq: None,
            provider: "codex".into(),
            traffic: None,
            monitor: None,
        };
        let headers = build_codex_headers(&auth, &ctx, false).unwrap();
        assert_eq!(
            headers.get("openai-beta").unwrap(),
            "responses=experimental"
        );
        assert_eq!(headers.get("session-id").unwrap(), "s");
        assert!(headers.get("session_id").is_none());
        assert_eq!(
            headers.get("x-codex-beta-features").unwrap(),
            "remote_compaction_v2"
        );
    }

    #[test]
    fn codex_headers_include_responses_lite_when_requested() {
        let auth = StoredAuth {
            access: "tok".into(),
            refresh: String::new(),
            account_id: None,
            expires: u64::MAX,
        };
        let ctx = RequestContext {
            req_id: "r".into(),
            session_id: None,
            session_seq: None,
            provider: "codex".into(),
            traffic: None,
            monitor: None,
        };
        let headers = build_codex_headers(&auth, &ctx, true).unwrap();
        assert_eq!(
            headers
                .get("x-openai-internal-codex-responses-lite")
                .unwrap(),
            "true"
        );
        assert_eq!(headers.get("originator").unwrap(), "codex_cli_rs");
        assert_eq!(default_user_agent(true), "codex_cli_rs");
    }

    #[test]
    fn codex_headers_omit_session_when_missing() {
        let auth = StoredAuth {
            access: "tok".into(),
            refresh: String::new(),
            account_id: None,
            expires: u64::MAX,
        };
        let ctx = RequestContext {
            req_id: "r".into(),
            session_id: None,
            session_seq: None,
            provider: "codex".into(),
            traffic: None,
            monitor: None,
        };
        let headers = build_codex_headers(&auth, &ctx, false).unwrap();
        assert!(headers.get("session-id").is_none());
        assert!(headers.get("x-client-request-id").is_none());
    }

    #[test]
    fn codex_headers_return_error_for_invalid_session_header() {
        let auth = StoredAuth {
            access: "tok".into(),
            refresh: String::new(),
            account_id: None,
            expires: u64::MAX,
        };
        let ctx = RequestContext {
            req_id: "r".into(),
            session_id: Some("bad\nsession".into()),
            session_seq: None,
            provider: "codex".into(),
            traffic: None,
            monitor: None,
        };
        let err = build_codex_headers(&auth, &ctx, false).unwrap_err();
        assert_eq!(err.status, 500);
        assert!(err.message.contains("session-id"));
    }

    #[test]
    fn build_websocket_request_removes_stream() {
        let input = vec![
            super::super::translate::request::ResponsesInputItem::Message {
                role: "user".to_string(),
                content: vec![
                    super::super::translate::request::ResponsesContentPart::InputText {
                        text: "hello".to_string(),
                    },
                ],
            },
        ];
        let req = ResponsesRequest {
            model: "gpt-5.5".to_string(),
            instructions: None,
            input,
            tools: None,
            tool_choice: None,
            store: false,
            stream: true,
            parallel_tool_calls: true,
            include: None,
            client_metadata: None,
            service_tier: None,
            prompt_cache_key: None,
            text: super::super::translate::request::ResponsesText {
                verbosity: Some("low".to_string()),
                format: None,
            },
            reasoning: None,
        };
        let payload = build_websocket_request(&req, None);
        assert_eq!(
            payload.get("type").and_then(|v| v.as_str()),
            Some("response.create")
        );
        assert!(payload.get("stream").is_none());
        assert!(payload.get("previous_response_id").is_none());
    }

    #[test]
    fn websocket_pool_owner_tracks_typed_continuation_opt_in() {
        let owner = ContinuationOwner::Agent("session".into(), "agent".into());
        let disabled = test_continuation(Some(owner.clone()), None, None, None, Some("disabled"));
        let first_enabled = test_continuation(
            Some(owner.clone()),
            Some(1),
            None,
            None,
            Some("missing_state"),
        );
        let append = test_continuation(Some(owner.clone()), Some(2), Some("resp_1"), Some(1), None);
        let missing_identity = test_continuation(None, None, None, None, Some("missing_identity"));

        assert_eq!(websocket_pool_owner(Some(&disabled)), None);
        assert_eq!(websocket_pool_owner(Some(&first_enabled)), Some(&owner));
        assert_eq!(websocket_pool_owner(Some(&append)), Some(&owner));
        assert_eq!(websocket_pool_owner(Some(&missing_identity)), None);
    }

    #[test]
    fn build_codex_headers_error_on_empty_access() {
        let auth = StoredAuth {
            access: "".into(),
            refresh: String::new(),
            account_id: None,
            expires: u64::MAX,
        };
        let ctx = RequestContext {
            req_id: "r".into(),
            session_id: None,
            session_seq: None,
            provider: "codex".into(),
            traffic: None,
            monitor: None,
        };
        let result = build_codex_headers(&auth, &ctx, false);
        assert!(
            result.is_ok(),
            "empty access should still produce valid Bearer header"
        );
    }

    #[test]
    fn codex_header_timeout_error_display() {
        let err = CodexHeaderTimeoutError { timeout_ms: 60000 };
        let display = format!("{err}");
        assert!(display.contains("60000"));
    }

    #[test]
    fn codex_transport_error_display() {
        let err = CodexTransportError {
            message: "connection reset".to_string(),
        };
        let display = format!("{err}");
        assert!(display.contains("connection reset"));
    }

    #[test]
    fn unauthorized_retry_distinguishes_auto_and_strict_websocket_handshakes() {
        let http_unauthorized = Ok(OwnerAwareCodexResponse::new(
            CodexResponse {
                body: Vec::new(),
                status: 401,
                headers: Vec::new(),
                transport: ActualTransport::Http,
            },
            None,
        ));
        let websocket_unauthorized = Err(CodexError {
            status: 401,
            message: "WebSocket connect error".to_string(),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocket,
        });
        let forbidden = Err(CodexError {
            status: 403,
            message: "Forbidden".to_string(),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocket,
        });
        let rejected_handshake = Err(CodexError {
            status: 401,
            message: "WebSocket connect error".to_string(),
            detail: Some("policy denied".to_string()),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocketHandshake,
        });
        let rejected_handshake_err = match &rejected_handshake {
            Err(error) => error,
            Ok(_) => panic!("expected rejected handshake"),
        };

        assert!(should_refresh_after_unauthorized(
            &http_unauthorized,
            false,
            crate::config::CodexTransport::Auto
        ));
        assert!(should_refresh_after_unauthorized(
            &websocket_unauthorized,
            false,
            crate::config::CodexTransport::Auto
        ));
        assert!(!should_refresh_after_unauthorized(
            &forbidden,
            false,
            crate::config::CodexTransport::Auto
        ));
        assert!(!should_refresh_after_unauthorized(
            &rejected_handshake,
            false,
            crate::config::CodexTransport::Auto
        ));
        assert!(should_refresh_after_unauthorized(
            &rejected_handshake,
            false,
            crate::config::CodexTransport::WebSocket
        ));
        assert!(!should_refresh_after_unauthorized(
            &http_unauthorized,
            true,
            crate::config::CodexTransport::Auto
        ));
        assert!(should_fallback_to_http(rejected_handshake_err));
    }

    #[test]
    fn informational_events_keep_live_continuation_retry_available() {
        assert!(!event_closes_live_retry_window(&serde_json::json!({
            "type": "codex.rate_limits",
            "rate_limits": {"limit_reached": false}
        })));
        assert!(!event_closes_live_retry_window(&serde_json::json!({
            "type": "keepalive"
        })));
        assert!(!event_closes_live_retry_window(&serde_json::json!({
            "type": "response.created"
        })));
        assert!(!event_closes_live_retry_window(&serde_json::json!({
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {"type": "message", "id": "msg_1"}
        })));
        assert!(event_closes_live_retry_window(&serde_json::json!({
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {"type": "function_call", "call_id": "call_1", "name": "Read"}
        })));
        assert!(event_closes_live_retry_window(&serde_json::json!({
            "type": "response.output_text.delta",
            "output_index": 0,
            "delta": "hello"
        })));
        assert!(event_closes_live_retry_window(&serde_json::json!({
            "type": "response.function_call_arguments.delta",
            "output_index": 0,
            "delta": "{}"
        })));
    }

    #[test]
    fn continuation_retry_requires_previous_response_id() {
        let owner = ContinuationOwner::Main("session".into());
        let append =
            test_continuation(Some(owner.clone()), Some(17), Some("resp_1"), Some(1), None);
        let initial =
            test_continuation(Some(owner.clone()), None, None, None, Some("missing_state"));
        let timeout = CodexError {
            status: 0,
            message: "WebSocket response start timeout after 60000ms".to_string(),
            detail: Some(
                super::super::websocket::WEBSOCKET_RESPONSE_START_TIMEOUT_DETAIL.to_string(),
            ),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocket,
        };
        let missing = CodexError {
            status: 0,
            message: "Previous response not found".to_string(),
            detail: Some("previous_response_not_found".to_string()),
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocket,
        };
        let idle = CodexError {
            status: 0,
            message: "WebSocket idle timeout after 60000ms".to_string(),
            detail: None,
            retry_after: None,
            usage_limit: None,
            origin: CodexErrorOrigin::WebSocket,
        };

        let full_context = full_context_continuation(Some(&append)).unwrap();
        assert_eq!(full_context.owner(), Some(&owner));
        assert_eq!(full_context.turn_id(), Some(17));
        assert_eq!(full_context.candidate().previous_response_id, None);
        assert_eq!(full_context.origin_socket_id(), None);
        assert_eq!(
            full_context.candidate().disabled_reason.as_deref(),
            Some("full_context_retry")
        );
        assert!(should_recover_append(&timeout, Some(&append)));
        assert!(should_recover_append(&missing, Some(&append)));
        assert!(!should_recover_append(&idle, Some(&append)));
        assert!(!should_recover_append(&timeout, Some(&initial)));
        assert!(!should_recover_append(&timeout, None));
    }
}
