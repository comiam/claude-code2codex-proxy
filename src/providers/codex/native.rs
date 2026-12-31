use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use http::{HeaderMap, HeaderName, StatusCode};
use serde_json::{Map, Value, json};

use crate::anthropic::sse::parse_sse_events;
use crate::config;
use crate::provider::RequestContext;
use crate::registry::normalize_incoming_model;
use crate::traffic::{
    MAX_SSE_CAPTURE_BYTES, MAX_STREAM_CAPTURE_EVENT_BYTES, MAX_STREAM_CAPTURE_EVENTS,
    MAX_STREAM_CAPTURE_FRAME_BYTES,
};

use super::client::{CodexError, CodexHttpClient};
use super::translate::model_allowlist::{
    MODEL_ALIASES, ResolvedModel, allowed_models_display, apply_model_override,
    assert_allowed_model, full_lane_web_search_model, service_tier_for_model, split_tier_suffix,
    uses_responses_lite_with_full_lane,
};

pub struct CodexNativeBackend {
    client: Arc<CodexHttpClient>,
}

impl Default for CodexNativeBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl CodexNativeBackend {
    pub fn new() -> Self {
        Self {
            client: Arc::new(CodexHttpClient::new()),
        }
    }

    pub async fn handle(&self, mut body: Value, ctx: RequestContext) -> Response {
        let resolved = match shape_native_request(&mut body, config::codex_full_lane()) {
            Ok(resolved) => resolved,
            Err(response) => return response,
        };
        if let Some(monitor) = ctx.monitor.as_ref() {
            monitor.model_resolved(&ctx.req_id, &resolved.model);
            monitor.upstream_started(&ctx.req_id);
        }

        let upstream = match self
            .client
            .post_native_responses(&body, &ctx, resolved.use_responses_lite, resolved.stream)
            .await
        {
            Ok(response) => response,
            Err(error) => return local_codex_error(error),
        };

        passthrough_response(upstream, ctx, self.client.body_idle_timeout_ms())
    }
}

struct NativeResolved {
    model: String,
    use_responses_lite: bool,
    stream: bool,
}

#[allow(clippy::result_large_err)]
pub fn validate_native_request_model(body: &Value) -> Result<String, Response> {
    let object = body.as_object().ok_or_else(|| {
        openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "Request body must be a JSON object",
            None,
            None,
        )
    })?;
    let requested = object
        .get("model")
        .and_then(Value::as_str)
        .filter(|model| !model.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "Missing or invalid 'model' in request body",
                Some("model"),
                None,
            )
        })?;
    validate_resolved_model(&requested, &resolve_native_model(&requested).model)?;
    Ok(requested)
}

#[allow(clippy::result_large_err)]
fn validate_resolved_model(requested: &str, model: &str) -> Result<(), Response> {
    assert_allowed_model(model).map_err(|error| {
        openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            format!(
                "Model '{requested}' resolves to unsupported model '{}'. Supported: {}",
                error.model,
                allowed_models_display()
            ),
            Some("model"),
            Some("model_not_supported"),
        )
    })
}

#[allow(clippy::result_large_err)]
fn shape_native_request(body: &mut Value, full_lane: bool) -> Result<NativeResolved, Response> {
    let requested = validate_native_request_model(body)?;
    let object = body
        .as_object_mut()
        .expect("validated native Responses body must be an object");

    let ResolvedModel {
        mut model,
        service_tier,
    } = apply_model_override(
        resolve_native_model(&requested),
        config::codex_model().as_deref(),
    );
    validate_resolved_model(&requested, &model)?;

    let hosted_web_search = has_native_hosted_web_search(object);
    if hosted_web_search {
        model = full_lane_web_search_model(&model).to_string();
    }
    object.insert("model".to_string(), Value::String(model.clone()));
    if let Some(tier) = service_tier
        && !object.contains_key("service_tier")
    {
        object.insert(
            "service_tier".to_string(),
            json!(service_tier_for_model(&model, tier)),
        );
    }

    Ok(NativeResolved {
        use_responses_lite: uses_responses_lite_with_full_lane(&model, full_lane)
            && !hosted_web_search,
        model,
        stream: object
            .get("stream")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    })
}

fn resolve_native_model(requested: &str) -> ResolvedModel {
    let normalized = normalize_incoming_model(requested);
    let (requested, service_tier) = match split_tier_suffix(&normalized) {
        Some((base, tier)) => (base, Some(tier)),
        None => (normalized.as_str(), None),
    };
    let model = MODEL_ALIASES
        .iter()
        .find(|(alias, _)| *alias == requested)
        .map(|(_, target)| *target)
        .unwrap_or(requested);
    ResolvedModel {
        model: model.to_string(),
        service_tier,
    }
}

fn has_native_hosted_web_search(object: &Map<String, Value>) -> bool {
    object
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| {
            tools.iter().any(|tool| {
                matches!(
                    tool.get("type").and_then(Value::as_str),
                    Some("web_search" | "web_search_preview")
                )
            })
        })
}

fn local_codex_error(error: CodexError) -> Response {
    let status = match error.status {
        401 => StatusCode::UNAUTHORIZED,
        403 => StatusCode::FORBIDDEN,
        429 => StatusCode::TOO_MANY_REQUESTS,
        400..=599 => StatusCode::from_u16(error.status).unwrap_or(StatusCode::BAD_GATEWAY),
        _ => StatusCode::BAD_GATEWAY,
    };
    let kind = match status {
        StatusCode::UNAUTHORIZED => "authentication_error",
        StatusCode::FORBIDDEN => "permission_error",
        StatusCode::TOO_MANY_REQUESTS => "rate_limit_error",
        _ => "api_error",
    };
    let message = error.detail.as_deref().unwrap_or(&error.message);
    let response = openai_error(status, kind, message, None, None);
    if let Some(retry_after) = error.retry_after
        && let Ok(value) = http::HeaderValue::from_str(&retry_after)
    {
        let (mut parts, body) = response.into_parts();
        parts.headers.insert(http::header::RETRY_AFTER, value);
        return Response::from_parts(parts, body);
    }
    response
}

pub fn openai_error(
    status: StatusCode,
    kind: &str,
    message: impl Into<String>,
    param: Option<&str>,
    code: Option<&str>,
) -> Response {
    (
        status,
        axum::Json(json!({
            "error": {
                "message": message.into(),
                "type": kind,
                "param": param,
                "code": code,
            }
        })),
    )
        .into_response()
}

#[derive(Clone, Default)]
pub struct NativeResponseOutcome {
    failure: Arc<Mutex<Option<String>>>,
}

impl NativeResponseOutcome {
    pub fn failure(&self) -> Option<String> {
        self.failure.lock().ok().and_then(|failure| failure.clone())
    }

    pub(crate) fn fail(&self, message: String) {
        if let Ok(mut failure) = self.failure.lock()
            && failure.is_none()
        {
            *failure = Some(message);
        }
    }
}

fn passthrough_response(
    upstream: reqwest::Response,
    ctx: RequestContext,
    body_idle_timeout_ms: u64,
) -> Response {
    let status = upstream.status();
    let headers = passthrough_headers(upstream.headers());
    let is_sse = upstream
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("text/event-stream"));
    let outcome = NativeResponseOutcome::default();
    let observer = NativeResponseObserver::new(ctx, is_sse, outcome.clone());
    let state = Some(NativeBodyState {
        stream: Box::pin(upstream.bytes_stream()),
        observer,
        body_idle_timeout_ms,
    });
    let stream = futures_util::stream::unfold(state, |state| async move {
        let mut state = state?;
        match tokio::time::timeout(
            Duration::from_millis(state.body_idle_timeout_ms),
            state.stream.next(),
        )
        .await
        {
            Ok(Some(Ok(chunk))) => {
                state.observer.observe(&chunk);
                Some((Ok::<Bytes, io::Error>(chunk), Some(state)))
            }
            Ok(Some(Err(error))) => {
                let message = format!("Native Responses body read failed: {error}");
                state.observer.finish("read_error");
                Some((Err(io::Error::other(message)), None))
            }
            Ok(None) => {
                state.observer.finish("complete");
                None
            }
            Err(_) => {
                let message = format!(
                    "Timed out waiting {}ms for the next Codex response body chunk",
                    state.body_idle_timeout_ms
                );
                state.observer.finish("idle_timeout");
                Some((Err(io::Error::new(io::ErrorKind::TimedOut, message)), None))
            }
        }
    });

    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response.extensions_mut().insert(outcome);
    response
}

fn passthrough_headers(upstream: &HeaderMap) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in upstream {
        if native_response_header_allowed(name) {
            headers.append(name.clone(), value.clone());
        }
    }
    headers
}

fn native_response_header_allowed(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "content-type"
            | "cache-control"
            | "retry-after"
            | "x-request-id"
            | "openai-processing-ms"
            | "openai-version"
    ) || name.as_str().starts_with("x-ratelimit-")
}

type UpstreamByteStream =
    Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send + 'static>>;

struct NativeBodyState {
    stream: UpstreamByteStream,
    observer: NativeResponseObserver,
    body_idle_timeout_ms: u64,
}

struct NativeResponseObserver {
    ctx: RequestContext,
    is_sse: bool,
    generation_started: bool,
    raw: Vec<u8>,
    raw_truncated: u64,
    pending: Vec<u8>,
    pending_scan: usize,
    discarding_oversized_frame: bool,
    pending_truncated: bool,
    captured_events: Vec<Value>,
    captured_event_bytes: usize,
    captured_events_truncated: u64,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    outcome: NativeResponseOutcome,
    finished: bool,
}

impl NativeResponseObserver {
    fn new(ctx: RequestContext, is_sse: bool, outcome: NativeResponseOutcome) -> Self {
        Self {
            ctx,
            is_sse,
            generation_started: false,
            raw: Vec::with_capacity(64 * 1024),
            raw_truncated: 0,
            pending: Vec::new(),
            pending_scan: 0,
            discarding_oversized_frame: false,
            pending_truncated: false,
            captured_events: Vec::new(),
            captured_event_bytes: 0,
            captured_events_truncated: 0,
            input_tokens: None,
            output_tokens: None,
            outcome,
            finished: false,
        }
    }

    fn observe(&mut self, chunk: &[u8]) {
        if !chunk.is_empty() && !self.generation_started {
            if let Some(monitor) = self.ctx.monitor.as_ref() {
                monitor.generation_started(&self.ctx.req_id);
            }
            self.generation_started = true;
        }
        self.capture_raw(chunk);

        let events = if self.is_sse {
            self.pending.extend_from_slice(chunk);
            self.drain_sse_events()
        } else {
            0
        };
        if let Some(monitor) = self.ctx.monitor.as_ref() {
            monitor.stream_progress(
                &self.ctx.req_id,
                chunk.len() as u64,
                events,
                self.input_tokens,
                self.output_tokens,
            );
        }
    }

    fn capture_raw(&mut self, chunk: &[u8]) {
        let remaining = MAX_SSE_CAPTURE_BYTES.saturating_sub(self.raw.len());
        let captured = remaining.min(chunk.len());
        self.raw.extend_from_slice(&chunk[..captured]);
        if captured < chunk.len() {
            self.raw_truncated = self
                .raw_truncated
                .saturating_add((chunk.len() - captured) as u64);
        }
    }

    fn drain_sse_events(&mut self) -> u64 {
        if self.discarding_oversized_frame {
            let Some((end, separator_len)) = find_sse_boundary(&self.pending) else {
                retain_boundary_prefix(&mut self.pending);
                return 0;
            };
            self.pending.drain(..end + separator_len);
            self.discarding_oversized_frame = false;
            self.pending_scan = 0;
        }

        let mut consumed = 0;
        let mut parsed = Vec::new();
        while let Some((relative_end, separator_len)) =
            find_sse_boundary_from(&self.pending, self.pending_scan)
        {
            let end = relative_end + separator_len;
            parsed.extend(parse_sse_events(&self.pending[consumed..end]));
            consumed = end;
            self.pending_scan = consumed;
        }
        if consumed > 0 {
            self.pending.drain(..consumed);
            self.pending_scan = 0;
        } else {
            self.pending_scan = self.pending.len().saturating_sub(3);
        }

        let mut count = 0_u64;
        for event in parsed {
            count += 1;
            if event.data == "[DONE]" {
                continue;
            }
            match serde_json::from_str::<Value>(&event.data) {
                Ok(value) => self.record_event(event.event.as_deref(), value),
                Err(_) => self.capture_event(json!({
                    "event": event.event,
                    "unparseable": true,
                    "bytes": event.data.len(),
                })),
            }
        }

        if self.pending.len() > MAX_STREAM_CAPTURE_FRAME_BYTES {
            self.pending_truncated = true;
            self.discarding_oversized_frame = true;
            retain_boundary_prefix(&mut self.pending);
            self.pending_scan = 0;
        }
        count
    }

    fn record_event(&mut self, event: Option<&str>, value: Value) {
        super::rate_limits::record_event(&value);
        self.update_usage(&value);
        self.update_outcome(&value);
        let mut captured = value;
        if let Some(event) = event
            && let Some(object) = captured.as_object_mut()
        {
            object
                .entry("_sse_event")
                .or_insert_with(|| Value::String(event.to_string()));
        }
        self.capture_event(captured);
    }

    fn capture_event(&mut self, value: Value) {
        if self.ctx.traffic.is_none() {
            return;
        }
        let bytes = serde_json::to_vec(&value).map_or(0, |value| value.len());
        if self.captured_events.len() < MAX_STREAM_CAPTURE_EVENTS
            && self.captured_event_bytes.saturating_add(bytes) <= MAX_STREAM_CAPTURE_EVENT_BYTES
        {
            self.captured_event_bytes += bytes;
            self.captured_events.push(value);
        } else {
            self.captured_events_truncated = self.captured_events_truncated.saturating_add(1);
        }
    }

    fn update_outcome(&self, value: &Value) {
        let event_type = value.get("type").and_then(Value::as_str);
        let has_error = value.get("error").is_some_and(|error| !error.is_null());
        let failed_status = value.get("status").and_then(Value::as_str) == Some("failed");
        if matches!(
            event_type,
            Some("response.failed" | "response.error" | "error")
        ) || has_error
            || failed_status
        {
            let message = value
                .pointer("/response/error/message")
                .or_else(|| value.pointer("/error/message"))
                .or_else(|| value.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("Native Responses stream failed");
            self.outcome.fail(message.to_string());
        }
    }

    fn update_usage(&mut self, value: &Value) {
        let usage = value
            .pointer("/response/usage")
            .or_else(|| value.get("usage"));
        if let Some(usage) = usage {
            self.input_tokens = usage
                .get("input_tokens")
                .and_then(Value::as_u64)
                .or(self.input_tokens);
            self.output_tokens = usage
                .get("output_tokens")
                .and_then(Value::as_u64)
                .or(self.output_tokens);
            if let Some(monitor) = self.ctx.monitor.as_ref()
                && let Some(tokens) = usage
                    .pointer("/input_tokens_details/cached_tokens")
                    .and_then(Value::as_u64)
            {
                monitor.typed_progress(
                    &self.ctx.req_id,
                    0,
                    0,
                    crate::monitor::UsageObservation {
                        cached_input_tokens: Some(tokens),
                        ..Default::default()
                    },
                );
            }
        }
    }

    fn finish(&mut self, outcome: &str) {
        if self.finished {
            return;
        }
        self.finished = true;
        if !self.is_sse
            && let Ok(value) = serde_json::from_slice::<Value>(&self.raw)
        {
            if outcome == "complete" && self.raw_truncated == 0 {
                super::rate_limits::record_event(&value);
            }
            self.update_usage(&value);
            self.update_outcome(&value);
            self.capture_event(value);
            if let Some(monitor) = self.ctx.monitor.as_ref() {
                monitor.usage_updated(&self.ctx.req_id, self.input_tokens, self.output_tokens);
            }
        }
        self.write_capture(outcome);
    }

    fn write_capture(&self, outcome: &str) {
        let Some(traffic) = self.ctx.traffic.as_deref() else {
            return;
        };
        if self.raw_truncated > 0 || self.pending_truncated || self.captured_events_truncated > 0 {
            traffic.omit();
        }
        if !self.raw.is_empty() {
            traffic.write_bytes(
                if self.is_sse {
                    "032-upstream-response-body.sse"
                } else {
                    "032-upstream-response-body.json"
                },
                &self.raw,
            );
        }
        for event in &self.captured_events {
            traffic.write_json_event("040-upstream-event", event);
        }
        traffic.write_json(
            "033-native-response-capture",
            &json!({
                "outcome": outcome,
                "capturedBytes": self.raw.len(),
                "truncatedBytes": self.raw_truncated,
                "pendingFrameTruncated": self.pending_truncated,
                "capturedEvents": self.captured_events.len(),
                "capturedEventBytes": self.captured_event_bytes,
                "truncatedEvents": self.captured_events_truncated,
                "inputTokens": self.input_tokens,
                "outputTokens": self.output_tokens,
            }),
        );
    }
}

impl Drop for NativeResponseObserver {
    fn drop(&mut self) {
        if !self.finished {
            self.finish("downstream_cancelled");
        }
    }
}

fn find_sse_boundary(bytes: &[u8]) -> Option<(usize, usize)> {
    find_sse_boundary_from(bytes, 0)
}

fn find_sse_boundary_from(bytes: &[u8], start: usize) -> Option<(usize, usize)> {
    for index in start.min(bytes.len())..bytes.len() {
        if bytes[index..].starts_with(b"\r\n\r\n") {
            return Some((index, 4));
        }
        if bytes[index..].starts_with(b"\n\n") || bytes[index..].starts_with(b"\r\r") {
            return Some((index, 2));
        }
    }
    None
}

fn retain_boundary_prefix(bytes: &mut Vec<u8>) {
    let keep = bytes.len().min(3);
    if bytes.len() > keep {
        bytes.drain(..bytes.len() - keep);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(body: Value) -> Value {
        body
    }

    fn observer_context() -> RequestContext {
        RequestContext {
            req_id: "native-test".into(),
            session_id: None,
            session_seq: None,
            provider: "codex".into(),
            traffic: None,
            monitor: None,
        }
    }

    #[test]
    fn failed_sse_event_records_native_outcome() {
        let outcome = NativeResponseOutcome::default();
        let mut observer = NativeResponseObserver::new(observer_context(), true, outcome.clone());
        observer.observe(
            b"event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"generation failed\"}}}\n\n",
        );

        assert_eq!(outcome.failure().as_deref(), Some("generation failed"));
    }

    #[test]
    fn cached_input_is_observed_for_native_json_and_sse_without_duplicate_totals() {
        for is_sse in [false, true] {
            let monitor = crate::monitor::MonitorHandle::default();
            let mut ctx = observer_context();
            monitor.request_started(
                &ctx.req_id,
                None,
                None,
                crate::monitor::EndpointKind::Responses,
            );
            ctx.monitor = Some(monitor.clone());
            let mut observer =
                NativeResponseObserver::new(ctx, is_sse, NativeResponseOutcome::default());
            let response = json!({"status":"completed", "usage": {
                "input_tokens":790845, "output_tokens":10,
                "input_tokens_details":{"cached_tokens":782848}
            }});
            let bytes = if is_sse {
                format!(
                    "data: {}\n\n",
                    json!({"type":"response.completed", "response": response})
                )
                .into_bytes()
            } else {
                serde_json::to_vec(&response).unwrap()
            };
            observer.observe(&bytes);
            observer.finish("complete");
            observer.finish("complete");
            let value = serde_json::to_value(crate::monitor::snapshot::MonitorSnapshot::from(
                monitor.snapshot(),
            ))
            .unwrap();
            assert_eq!(
                value["active"][0]["usage"]["cached_input_tokens"], 782848,
                "is_sse={is_sse}"
            );
            assert_eq!(
                value["sessions"][0]["cached_input_tokens"], 782848,
                "is_sse={is_sse}"
            );
        }
    }

    #[test]
    fn completed_json_with_null_error_stays_successful() {
        let outcome = NativeResponseOutcome::default();
        let mut observer = NativeResponseObserver::new(observer_context(), false, outcome.clone());
        observer
            .observe(br#"{"id":"resp_ok","object":"response","status":"completed","error":null}"#);
        observer.finish("complete");

        assert_eq!(outcome.failure(), None);
    }

    #[test]
    fn failed_json_records_error_message() {
        let outcome = NativeResponseOutcome::default();
        let mut observer = NativeResponseObserver::new(observer_context(), false, outcome.clone());
        observer.observe(
            br#"{"id":"resp_failed","object":"response","status":"failed","error":{"message":"request failed"}}"#,
        );
        observer.finish("complete");

        assert_eq!(outcome.failure().as_deref(), Some("request failed"));
    }

    #[test]
    fn response_error_event_records_failure() {
        let outcome = NativeResponseOutcome::default();
        let mut observer = NativeResponseObserver::new(observer_context(), true, outcome.clone());
        observer.observe(
            b"event: response.error\ndata: {\"type\":\"response.error\",\"response\":{\"error\":{\"message\":\"stream error\"}}}\n\n",
        );

        assert_eq!(outcome.failure().as_deref(), Some("stream error"));
    }

    #[test]
    fn sse_capture_respects_raw_byte_limit() {
        let writer = crate::logging::writer::FixtureWriter::new();
        let _scope = writer.enter();
        let temp = tempfile::TempDir::new().unwrap();
        let mut context = observer_context();
        context.traffic = Some(Arc::new(crate::traffic::test_capture(
            temp.path().to_path_buf(),
        )));
        let mut observer =
            NativeResponseObserver::new(context, true, NativeResponseOutcome::default());
        let event = format!(
            "data: {{\"type\":\"response.output_text.delta\",\"delta\":\"{}\"}}\n\n",
            "x".repeat(2_000)
        );
        for _ in 0..=MAX_SSE_CAPTURE_BYTES / event.len() {
            observer.observe(event.as_bytes());
        }
        assert_eq!(observer.raw.len(), MAX_SSE_CAPTURE_BYTES);
        assert!(observer.raw_truncated > 0);
        observer.finish("complete");
        drop(observer);
        writer.flush();
    }

    #[test]
    fn event_capture_obeys_count_limit() {
        let writer = crate::logging::writer::FixtureWriter::new();
        let _scope = writer.enter();
        let temp = tempfile::TempDir::new().unwrap();
        let outcome = NativeResponseOutcome::default();
        let mut context = observer_context();
        context.traffic = Some(Arc::new(crate::traffic::test_capture(
            temp.path().to_path_buf(),
        )));
        let mut observer = NativeResponseObserver::new(context, true, outcome);
        for index in 0..MAX_STREAM_CAPTURE_EVENTS + 10 {
            observer.capture_event(json!({"index": index}));
        }

        assert_eq!(observer.captured_events.len(), MAX_STREAM_CAPTURE_EVENTS);
        assert_eq!(observer.captured_events_truncated, 10);
        observer.finish("complete");
        drop(observer);

        writer.flush();
        let marker = std::fs::read_dir(temp.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .ends_with("capture-completion.json")
            })
            .unwrap();
        let marker: Value = serde_json::from_slice(&std::fs::read(marker).unwrap()).unwrap();
        assert_eq!(
            marker["complete"], false,
            "truncated event capture must be incomplete"
        );
        assert_eq!(marker["dropped"], 1);
    }

    #[test]
    fn native_request_requires_object_and_model() {
        assert!(shape_native_request(&mut json!([]), false).is_err());
        assert!(shape_native_request(&mut json!({}), false).is_err());
        assert!(shape_native_request(&mut json!({"model": 7}), false).is_err());
    }

    #[test]
    fn native_request_resolves_alias_and_fast_tier() {
        let mut body = request(json!({"model":"claude-opus-5","input":[]}));
        let resolved = shape_native_request(&mut body, false).unwrap();
        assert_eq!(resolved.model, "gpt-6-sol");
        assert_eq!(body["model"], "gpt-6-sol");
        assert!(resolved.use_responses_lite);

        let mut fast = request(json!({"model":"gpt-5.4-fast","input":[]}));
        let resolved = shape_native_request(&mut fast, false).unwrap();
        assert_eq!(resolved.model, "gpt-5.4");
        assert_eq!(fast["service_tier"], "priority");
    }

    #[test]
    fn native_request_resolves_gpt_6_1_terra_on_lite() {
        for (model, tier) in [
            ("gpt-6.1-terra", None),
            ("gpt-6.1-terra-fast", Some("priority")),
        ] {
            let mut body = request(json!({"model":model,"input":[]}));
            let resolved = shape_native_request(&mut body, false).unwrap();
            assert_eq!(resolved.model, "gpt-6.1-terra");
            assert!(resolved.use_responses_lite);
            assert_eq!(body["model"], "gpt-6.1-terra");
            assert_eq!(body.get("service_tier").and_then(Value::as_str), tier);
        }
    }

    #[test]
    fn review_products_native_applies_validated_model_override() {
        let dir = tempfile::tempdir().unwrap();
        for (override_model, model, tier, lite) in [
            (None, "gpt-6-astra", "ultrafast", true),
            (Some("gpt-5.5"), "gpt-5.5", "priority", false),
            (Some("gpt-6.1-sol-fast"), "gpt-6.1-sol", "priority", true),
            (Some("gpt-6-luna-fast"), "gpt-6-luna", "priority", true),
        ] {
            let mut env = std::collections::HashMap::from([(
                "CCP_CONFIG_DIR".into(),
                dir.path().display().to_string(),
            )]);
            if let Some(model) = override_model {
                env.insert("CCP_CODEX_MODEL".into(), model.into());
            }
            config::CodexRequestSettings::for_env(env).sync_scope(|| {
                let request = json!({"model":"gpt-6-astra-ultrafast[1m]","input":"hello"});
                let mut body = request.clone();
                let resolved = shape_native_request(&mut body, false).unwrap();
                assert_eq!(body["model"], model, "override {override_model:?}");
                assert_eq!(resolved.model, model);
                assert_eq!(body["service_tier"], tier);
                assert_eq!(resolved.use_responses_lite, lite);

                let mut explicit = request.clone();
                explicit["service_tier"] = json!("flex");
                shape_native_request(&mut explicit, false).unwrap();
                assert_eq!(explicit["service_tier"], "flex");

                if override_model == Some("gpt-6-luna-fast") {
                    let mut search = request;
                    search["tools"] = json!([{"type":"web_search"}]);
                    let resolved = shape_native_request(&mut search, false).unwrap();
                    assert_eq!(search["model"], "gpt-6-sol");
                    assert_eq!(search["service_tier"], "priority");
                    assert!(!resolved.use_responses_lite);
                }
            });
        }
    }

    #[test]
    fn review_products_native_rejects_unknown_request_or_override() {
        let dir = tempfile::tempdir().unwrap();
        for (requested, override_model) in [
            ("synthetic-model[1m]", "gpt-5.5"),
            ("gpt-6-luna-ultrafast", "gpt-5.5"),
            ("gpt-5.5", "synthetic-model"),
            ("gpt-5.5", "gpt-6-luna-ultrafast"),
        ] {
            config::CodexRequestSettings::for_env(std::collections::HashMap::from([
                ("CCP_CONFIG_DIR".into(), dir.path().display().to_string()),
                ("CCP_CODEX_MODEL".into(), override_model.into()),
            ]))
            .sync_scope(|| {
                let mut body = json!({"model":requested,"input":"hello"});
                let error = shape_native_request(&mut body, false).err().unwrap();
                assert_eq!(error.status(), StatusCode::BAD_REQUEST);
            });
        }
    }

    #[test]
    fn native_request_preserves_parallel_tool_calls() {
        for parallel in [false, true] {
            let mut body = request(json!({
                "model":"gpt-5.4",
                "input":[],
                "parallel_tool_calls":parallel
            }));
            shape_native_request(&mut body, false).unwrap();
            assert_eq!(body["parallel_tool_calls"], parallel);
        }
    }

    #[test]
    fn native_full_lane_preserves_parallel_choice_and_luna_remaps() {
        for (model, full_model, lite_only) in [
            ("gpt-6.1-terra-fast", "gpt-6.1-terra", false),
            ("gpt-6-sol", "gpt-6-sol", false),
            ("gpt-5.6-luna", "gpt-5.6-sol", true),
            ("gpt-6-luna", "gpt-6-sol", true),
        ] {
            for full_lane in [false, true] {
                for parallel in [false, true] {
                    for hosted_search in [false, true] {
                        let mut body = request(json!({
                            "model": model, "input": [], "parallel_tool_calls": parallel,
                            "tools": if hosted_search { json!([{"type":"web_search"}]) } else { json!([]) },
                        }));
                        let resolved = shape_native_request(&mut body, full_lane).unwrap();
                        assert_eq!(
                            resolved.use_responses_lite,
                            !hosted_search && (!full_lane || lite_only)
                        );
                        assert_eq!(body["parallel_tool_calls"], parallel);
                        if hosted_search || !lite_only {
                            assert_eq!(resolved.model, full_model);
                        } else {
                            assert_eq!(resolved.model, model);
                        }
                        if model.ends_with("-fast") {
                            assert_eq!(body["service_tier"], "priority");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn native_request_resolves_ultrafast_tier() {
        let mut body = request(json!({"model":"gpt-6-astra-ultrafast","input":[]}));
        let resolved = shape_native_request(&mut body, false).unwrap();
        assert_eq!(resolved.model, "gpt-6-astra");
        assert_eq!(body["model"], "gpt-6-astra");
        assert_eq!(body["service_tier"], "ultrafast");

        let mut explicit = request(json!({
            "model":"gpt-6-astra-ultrafast",
            "service_tier":"priority",
            "input":[]
        }));
        shape_native_request(&mut explicit, false).unwrap();
        assert_eq!(explicit["service_tier"], "priority");
    }

    #[test]
    fn native_request_rejects_ultrafast_suffix_without_the_tier() {
        let mut body = request(json!({"model":"gpt-6-sol-ultrafast","input":[]}));
        let response = shape_native_request(&mut body, false).err().unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn explicit_service_tier_is_preserved() {
        let mut body = request(json!({
            "model":"gpt-5.4-fast",
            "service_tier":"flex",
            "input":[]
        }));
        shape_native_request(&mut body, false).unwrap();
        assert_eq!(body["service_tier"], "flex");
    }

    #[test]
    fn hosted_search_uses_full_lane_and_upgrades_luna() {
        for tool_type in ["web_search", "web_search_preview"] {
            let mut body = request(json!({
                "model":"gpt-5.6-luna",
                "tools":[{"type":tool_type}],
                "input":[]
            }));
            let resolved = shape_native_request(&mut body, false).unwrap();
            assert_eq!(resolved.model, "gpt-5.6-sol");
            assert!(!resolved.use_responses_lite);
        }
    }

    #[tokio::test]
    async fn openai_error_has_native_envelope() {
        let response = openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "bad model",
            Some("model"),
            Some("invalid"),
        );
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(value.get("type").is_none());
        assert_eq!(value["error"]["type"], "invalid_request_error");
        assert_eq!(value["error"]["param"], "model");
        assert_eq!(value["error"]["code"], "invalid");
    }

    #[test]
    fn response_headers_use_allowlist() {
        let mut upstream = HeaderMap::new();
        upstream.insert(
            http::header::CONTENT_TYPE,
            "text/event-stream".parse().unwrap(),
        );
        upstream.insert(http::header::SET_COOKIE, "secret=1".parse().unwrap());
        upstream.insert(http::header::CONTENT_LENGTH, "12".parse().unwrap());
        upstream.insert("x-request-id", "req_1".parse().unwrap());
        upstream.insert("x-ratelimit-remaining-requests", "2".parse().unwrap());

        let headers = passthrough_headers(&upstream);
        assert_eq!(
            headers.get(http::header::CONTENT_TYPE).unwrap(),
            "text/event-stream"
        );
        assert_eq!(headers.get("x-request-id").unwrap(), "req_1");
        assert_eq!(headers.get("x-ratelimit-remaining-requests").unwrap(), "2");
        assert!(headers.get(http::header::SET_COOKIE).is_none());
        assert!(headers.get(http::header::CONTENT_LENGTH).is_none());
    }

    #[test]
    fn sse_boundary_handles_lf_and_crlf() {
        assert_eq!(find_sse_boundary(b"data: {}\n\nnext"), Some((8, 2)));
        assert_eq!(find_sse_boundary(b"data: {}\r\n\r\nnext"), Some((8, 4)));
        assert_eq!(find_sse_boundary(b"data: {}"), None);
    }
}
