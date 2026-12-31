use std::{collections::VecDeque, io, ops::ControlFlow, pin::Pin, time::Duration};

use axum::{body::Body, response::Response};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use http::{HeaderMap, StatusCode};
use serde_json::{Value, json};

use crate::providers::codex::{client::HttpSseDecoder, native::NativeResponseOutcome};
use crate::{provider::RequestContext, traffic::MAX_SSE_CAPTURE_BYTES};

use super::{
    ChatError,
    response::{CompletionState, TextProgress, incomplete_stream},
};

type UpstreamStream = Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>;

pub fn streaming_response(
    upstream: reqwest::Response,
    ctx: RequestContext,
    model: String,
    include_usage: bool,
    body_idle_timeout_ms: u64,
) -> Response {
    let outcome = NativeResponseOutcome::default();
    let state = StreamState {
        upstream: Box::pin(upstream.bytes_stream()),
        decoder: HttpSseDecoder::default(),
        output: VecDeque::new(),
        completion: CompletionState::new(&model),
        text_progress: TextProgress::default(),
        chunk_id: None,
        include_usage,
        ended: false,
        generation_started: false,
        ctx,
        outcome: outcome.clone(),
        body_idle_timeout_ms,
        raw: Vec::new(),
        raw_truncated: 0,
    };
    let stream =
        futures_util::stream::unfold(Some(state), |state| async move { next_frame(state).await });
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("text/event-stream"),
    );
    response.headers_mut().insert(
        http::header::CACHE_CONTROL,
        http::HeaderValue::from_static("no-cache"),
    );
    response.extensions_mut().insert(outcome);
    response
}

async fn next_frame(
    state: Option<StreamState>,
) -> Option<(Result<Bytes, io::Error>, Option<StreamState>)> {
    let mut state = state?;
    loop {
        if let Some(frame) = state.output.pop_front() {
            let next = if state.ended && state.output.is_empty() {
                state.finish_capture("complete");
                None
            } else {
                Some(state)
            };
            return Some((Ok(frame), next));
        }
        if state.ended {
            state.finish_capture("complete");
            return None;
        }
        match tokio::time::timeout(
            Duration::from_millis(state.body_idle_timeout_ms),
            state.upstream.next(),
        )
        .await
        {
            Ok(Some(Ok(chunk))) => state.observe_chunk(&chunk),
            Ok(Some(Err(error))) => {
                state.fail(ChatError::upstream(format!(
                    "Codex response body read failed: {error}"
                )));
            }
            Ok(None) => state.fail(incomplete_stream()),
            Err(_) => {
                state.fail(ChatError::timeout(format!(
                    "Timed out waiting {}ms for the next Codex response body chunk",
                    state.body_idle_timeout_ms
                )));
            }
        }
    }
}

struct StreamState {
    upstream: UpstreamStream,
    decoder: HttpSseDecoder,
    output: VecDeque<Bytes>,
    completion: CompletionState,
    text_progress: TextProgress,
    chunk_id: Option<String>,
    include_usage: bool,
    ended: bool,
    generation_started: bool,
    ctx: RequestContext,
    outcome: NativeResponseOutcome,
    body_idle_timeout_ms: u64,
    raw: Vec<u8>,
    raw_truncated: u64,
}

impl StreamState {
    fn observe_chunk(&mut self, chunk: &[u8]) {
        if !chunk.is_empty() && !self.generation_started {
            if let Some(monitor) = self.ctx.monitor.as_ref() {
                monitor.generation_started(&self.ctx.req_id);
            }
            self.generation_started = true;
        }
        let remaining = MAX_SSE_CAPTURE_BYTES.saturating_sub(self.raw.len());
        let captured = remaining.min(chunk.len());
        self.raw.extend_from_slice(&chunk[..captured]);
        self.raw_truncated = self
            .raw_truncated
            .saturating_add((chunk.len() - captured) as u64);
        let mut event_count = 0;
        let mut decoder = std::mem::take(&mut self.decoder);
        let result = decoder.visit(chunk, |event| {
            event_count += 1;
            if let Some(payload) = event.payload {
                self.observe_event(&payload);
            }
            if self.ended {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        match result {
            Ok(ControlFlow::Continue(())) => self.decoder = decoder,
            Ok(ControlFlow::Break(())) => {}
            Err(error) => self.fail(ChatError::upstream(error.message)),
        }
        if let Some(monitor) = self.ctx.monitor.as_ref() {
            monitor.stream_progress(
                &self.ctx.req_id,
                chunk.len() as u64,
                event_count,
                Some(self.completion.usage.prompt_tokens),
                Some(self.completion.usage.completion_tokens),
            );
        }
    }

    fn observe_event(&mut self, event: &Value) {
        super::super::rate_limits::record_event(event);
        if let Some(traffic) = self.ctx.traffic.as_deref() {
            traffic.write_json_event("040-upstream-event", event);
        }
        match self
            .completion
            .observe_with_snapshots(event, &mut self.text_progress)
        {
            Ok(Some(delta)) => {
                // Once the first chunk is queued, later upstream metadata
                // may update the completion but not this stream's wire ID.
                let send_role = self.chunk_id.is_none();
                let id = self
                    .chunk_id
                    .get_or_insert_with(|| self.completion.id.clone());
                if send_role {
                    self.output.push_back(sse(json!({
                        "id": id.as_str(),
                        "object": "chat.completion.chunk",
                        "created": self.completion.created,
                        "model": self.completion.model,
                        "choices": [{"index":0,"delta":{"role":"assistant"},"finish_reason":null}],
                    })));
                }
                self.output.push_back(sse(json!({
                    "id": id.as_str(),
                    "object": "chat.completion.chunk",
                    "created": self.completion.created,
                    "model": self.completion.model,
                    "choices": [{"index":0,"delta":{"content":delta},"finish_reason":null}],
                })));
            }
            Ok(None) => {}
            Err(error) => {
                self.fail(error);
                return;
            }
        }
        if self.completion.completed {
            self.finish_success();
        }
    }

    fn finish_success(&mut self) {
        if self.ended {
            return;
        }
        if self.completion.text.is_empty() {
            self.fail(ChatError::upstream("Codex completed without output text"));
            return;
        }
        let mut terminal = json!({
            "id": self.chunk_id.as_deref().unwrap_or(&self.completion.id),
            "object": "chat.completion.chunk",
            "created": self.completion.created,
            "model": self.completion.model,
            "choices": [{"index":0,"delta":{},"finish_reason":self.completion.finish_reason}],
        });
        if self.include_usage {
            terminal["usage"] = self.completion.usage.value();
        }
        if let Some(monitor) = self.ctx.monitor.as_ref() {
            monitor.usage_updated(
                &self.ctx.req_id,
                Some(self.completion.usage.prompt_tokens),
                Some(self.completion.usage.completion_tokens),
            );
        }
        self.output.push_back(sse(terminal));
        self.output
            .push_back(Bytes::from_static(b"data: [DONE]\n\n"));
        self.ended = true;
    }

    fn fail(&mut self, error: ChatError) {
        if self.ended {
            return;
        }
        self.outcome.fail(error.message.clone());
        self.output.push_back(sse(error.value()));
        self.output
            .push_back(Bytes::from_static(b"data: [DONE]\n\n"));
        self.ended = true;
    }

    fn finish_capture(&mut self, capture_outcome: &str) {
        let Some(traffic) = self.ctx.traffic.as_deref() else {
            return;
        };
        if self.raw_truncated > 0 {
            traffic.omit();
        }
        if !self.raw.is_empty() {
            traffic.write_bytes("032-upstream-response-body.sse", &self.raw);
        }
        traffic.write_json(
            "033-chat-completions-response-capture",
            &json!({
                "outcome": capture_outcome,
                "capturedBytes": self.raw.len(),
                "truncatedBytes": self.raw_truncated,
                "inputTokens": self.completion.usage.prompt_tokens,
                "outputTokens": self.completion.usage.completion_tokens,
            }),
        );
    }
}

impl Drop for StreamState {
    fn drop(&mut self) {
        if !self.ended {
            self.finish_capture("downstream_cancelled");
        }
    }
}

fn sse(value: Value) -> Bytes {
    Bytes::from(format!(
        "data: {}\n\n",
        serde_json::to_string(&value).unwrap()
    ))
}

pub fn response_headers(upstream: &HeaderMap) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for name in [
        "retry-after",
        "x-request-id",
        "openai-processing-ms",
        "openai-version",
    ] {
        if let Some(value) = upstream.get(name) {
            headers.insert(name, value.clone());
        }
    }
    for (name, value) in upstream {
        if name.as_str().starts_with("x-ratelimit-") {
            headers.append(name.clone(), value.clone());
        }
    }
    headers
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::anthropic::sse::{encode_sse_event, parse_sse_events};
    use crate::providers::codex::chat_completions::response::aggregate_sse;

    const DELTA: &str = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"dé\"}";
    const TERMINAL: &str = "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"id\":\"resp_chat_fixture\",\"usage\":{\"input_tokens\":3,\"output_tokens\":2}}}";
    const FAILED: &str = "data: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"input exceeds context window\"}}}";

    fn mock_stream(chunks: Vec<Bytes>) -> StreamState {
        StreamState {
            upstream: Box::pin(futures_util::stream::iter(chunks.into_iter().map(Ok))),
            decoder: HttpSseDecoder::default(),
            output: VecDeque::new(),
            completion: CompletionState::new("fixture-model"),
            text_progress: TextProgress::default(),
            chunk_id: None,
            include_usage: true,
            ended: false,
            generation_started: false,
            ctx: RequestContext {
                req_id: "chat-fixture".into(),
                session_id: None,
                session_seq: None,
                provider: "codex".into(),
                traffic: None,
                monitor: None,
            },
            outcome: NativeResponseOutcome::default(),
            body_idle_timeout_ms: 1_000,
            raw: Vec::new(),
            raw_truncated: 0,
        }
    }

    fn response_events(body: &[u8]) -> Vec<Value> {
        let mut frames = parse_sse_events(body);
        assert_eq!(frames.pop().unwrap().data, "[DONE]");
        frames
            .into_iter()
            .map(|frame| serde_json::from_str(&frame.data).unwrap())
            .collect()
    }

    async fn stream_events(chunks: Vec<Bytes>) -> Vec<Value> {
        let mut state = Some(mock_stream(chunks));
        let mut body = Vec::new();
        while let Some((frame, next)) = next_frame(state).await {
            body.extend_from_slice(&frame.unwrap());
            state = next;
        }
        response_events(&body)
    }

    fn next_item_frames(deltas: impl IntoIterator<Item = Value>, snapshot: Value) -> Vec<Bytes> {
        [
            json!({"type":"response.created","response":{"id":"resp_chat_fixture"}}),
            json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"vu "}),
        ]
        .into_iter()
        .chain(deltas)
        .chain([snapshot])
        .map(|event| Bytes::from(encode_sse_event(None, &event.to_string())))
        .chain([Bytes::from(format!("{TERMINAL}\n\n"))])
        .collect()
    }

    fn next_item_delta() -> Value {
        json!({"type":"response.output_text.delta","output_index":2,"item_id":"msg_next","delta":"dé"})
    }

    fn next_item_snapshot() -> Value {
        json!({"type":"response.output_item.done","output_index":2,"item":{
            "id":"msg_next","type":"message","role":"assistant","content":[
                {"type":"output_text","text":"déjà"}
            ]
        }})
    }

    fn mixed_part_frames(missing_first: bool, content_index: u64) -> Vec<Bytes> {
        let mut missing = next_item_delta();
        let mut indexed = next_item_delta();
        indexed["content_index"] = json!(content_index);
        let mut snapshot = next_item_snapshot();
        let deltas = if missing_first {
            missing["delta"] = json!("d");
            indexed["delta"] = json!("é");
            [missing, indexed]
        } else {
            missing["delta"] = json!("m");
            snapshot["item"]["content"] = json!([
                {"type":"output_text","text":"déjà "}, {"type":"output_text","text":"mot"}
            ]);
            [indexed, missing]
        };
        next_item_frames(deltas, snapshot)
    }

    fn assert_buffered_parts(frames: &[Bytes], expected: &str) {
        let result = aggregate_sse(&frames.concat(), "fixture-model").unwrap();
        assert_eq!(
            result["choices"][0]["message"],
            json!({"role":"assistant","content":expected})
        );
        assert_eq!(result["id"], "chatcmpl-chat_fixture");
        assert_eq!(result["choices"][0]["finish_reason"], "stop");
        assert_eq!(
            result["usage"],
            json!({"prompt_tokens":3,"completion_tokens":2,"total_tokens":5})
        );
    }

    fn assert_live_parts(frames: &[Bytes], expected: &[&str]) {
        assert_live_parts_with_terminal(frames, expected, expected.len());
    }

    fn assert_live_parts_with_terminal(frames: &[Bytes], expected: &[&str], early_parts: usize) {
        let (terminal, prefix) = frames.split_last().unwrap();
        let mut live = mock_stream(Vec::new());
        for chunk in prefix {
            live.observe_chunk(chunk);
        }
        assert!(!live.ended);
        let early_frames = live.output.len();
        live.observe_chunk(terminal);
        let chunks = response_events(&live.output.make_contiguous().concat());
        let parts: Vec<_> = chunks
            .iter()
            .filter_map(|chunk| chunk["choices"][0]["delta"]["content"].as_str())
            .collect();
        assert_eq!(parts, expected);
        assert_eq!(early_frames, early_parts + usize::from(early_parts > 0));
        assert_eq!(chunks.len(), expected.len() + 2);
        assert_eq!(
            chunks[0]["choices"][0]["delta"],
            json!({"role":"assistant"})
        );
        assert!(
            chunks
                .iter()
                .all(|chunk| chunk["id"] == "chatcmpl-chat_fixture")
        );
        let terminal = chunks.last().unwrap();
        assert_eq!(terminal["choices"][0]["finish_reason"], "stop");
        assert_eq!(
            terminal["usage"],
            json!({"prompt_tokens":3,"completion_tokens":2,"total_tokens":5})
        );
    }

    #[test]
    fn chat_mixed_part_addresses_reject_ambiguous_buffered_snapshot() {
        assert_buffered_parts(&mixed_part_frames(false, 0), "vu dém");
    }

    #[test]
    fn chat_mixed_part_addresses_reject_ambiguous_live_snapshot() {
        assert_live_parts(&mixed_part_frames(false, 0), &["vu ", "dé", "m"]);
    }

    #[test]
    fn chat_mixed_part_addresses_recover_buffered_suffix() {
        assert_buffered_parts(&mixed_part_frames(true, 0), "vu déjà");
    }

    #[test]
    fn chat_mixed_part_addresses_recover_live_suffix() {
        assert_live_parts(&mixed_part_frames(true, 0), &["vu ", "d", "é", "jà"]);
    }

    #[test]
    fn chat_mixed_part_addresses_reject_conflicting_buffered_snapshot() {
        assert_buffered_parts(&mixed_part_frames(true, 1), "vu dé");
    }

    #[test]
    fn chat_mixed_part_addresses_reject_conflicting_live_snapshot() {
        assert_live_parts(&mixed_part_frames(true, 1), &["vu ", "d", "é"]);
    }

    #[test]
    fn chat_next_item_without_content_index_recovers_buffered_suffix() {
        assert_buffered_parts(
            &next_item_frames([next_item_delta()], next_item_snapshot()),
            "vu déjà",
        );
    }

    #[tokio::test]
    async fn chat_next_item_without_content_index_recovers_live_suffix() {
        let mut snapshot = next_item_snapshot();
        // The only text part need not be at content index zero.
        snapshot["item"]["content"] = json!([
            {"type":"refusal","refusal":"not text"}, {"type":"output_text","text":"déjà"}
        ]);
        let frames = next_item_frames([next_item_delta()], snapshot);
        let mut state = Some(mock_stream(frames));
        let mut body = Vec::new();
        for _ in 0..4 {
            let (frame, next) = next_frame(state).await.unwrap();
            body.extend_from_slice(&frame.unwrap());
            state = next;
        }
        assert!(
            !state.as_ref().unwrap().ended,
            "suffix must arrive before terminal"
        );
        while let Some((frame, next)) = next_frame(state).await {
            body.extend_from_slice(&frame.unwrap());
            state = next;
        }
        let chunks = response_events(&body);
        assert!(
            chunks
                .iter()
                .all(|chunk| chunk["id"] == "chatcmpl-chat_fixture")
        );
        let deltas: Vec<_> = chunks
            .iter()
            .map(|chunk| &chunk["choices"][0]["delta"])
            .collect();
        assert_eq!(
            deltas,
            [
                &json!({"role":"assistant"}),
                &json!({"content":"vu "}),
                &json!({"content":"dé"}),
                &json!({"content":"jà"}),
                &json!({})
            ]
        );
        let terminal = chunks.last().unwrap();
        assert_eq!(terminal["choices"][0]["finish_reason"], "stop");
        assert_eq!(
            terminal["usage"],
            json!({"prompt_tokens":3,"completion_tokens":2,"total_tokens":5})
        );
    }

    #[tokio::test]
    async fn chat_next_item_without_content_index_requires_unambiguous_snapshot() {
        for (pointer, value) in [
            ("/output_index", json!(3)),
            ("/item/id", json!("msg_other")),
            ("/item/content/0/text", json!("dès")),
            (
                "/item/content",
                json!([{"type":"output_text","text":"déjà"},{"type":"output_text","text":"deux"}]),
            ),
            (
                "/item/content",
                json!([{"type":"output_text"},{"type":"output_text","text":"déjà"}]),
            ),
        ] {
            let mut snapshot = next_item_snapshot();
            *snapshot.pointer_mut(pointer).unwrap() = value;
            let frames = next_item_frames([next_item_delta()], snapshot);
            let result = aggregate_sse(&frames.concat(), "fixture-model").unwrap();
            assert_eq!(
                result["choices"][0]["message"]["content"], "vu dé",
                "{pointer}"
            );
            let chunks = stream_events(frames).await;
            let content: Vec<_> = chunks
                .iter()
                .filter_map(|chunk| chunk["choices"][0]["delta"]["content"].as_str())
                .collect();
            assert_eq!(content, ["vu ", "dé"], "{pointer}");
        }
    }

    fn snapshot_address_frames(events: impl IntoIterator<Item = Value>) -> Vec<Bytes> {
        std::iter::once(json!({"type":"response.created","response":{"id":"resp_chat_fixture"}}))
            .chain(events)
            .map(|event| Bytes::from(encode_sse_event(None, &event.to_string())))
            .collect()
    }

    fn terminal_with_output(output: &[Value]) -> Value {
        json!({"type":"response.completed","response":{
            "id":"resp_chat_fixture","status":"completed","output":output,
            "usage":{"input_tokens":3,"output_tokens":2}
        }})
    }

    fn multipart_frames(include_output_index: bool) -> Vec<Bytes> {
        let mut snapshot = json!({"type":"response.output_text.done","text":"vu "});
        if include_output_index {
            snapshot["output_index"] = json!(0);
        }
        snapshot_address_frames([
            json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"vu "}),
            json!({"type":"response.output_text.delta","output_index":0,"content_index":1,"delta":"v"}),
            snapshot,
            terminal_with_output(&[json!({"type":"message","role":"assistant","content":[
                {"type":"output_text","text":"vu "}, {"type":"output_text","text":"vif"}
            ]})]),
        ])
    }

    #[test]
    fn chat_final_buffered_ignores_part_snapshot_without_index_in_multipart_item() {
        for include_output_index in [true, false] {
            assert_buffered_parts(&multipart_frames(include_output_index), "vu vif");
        }
    }

    #[test]
    fn chat_final_live_ignores_part_snapshot_without_index_in_multipart_item() {
        for include_output_index in [true, false] {
            assert_live_parts_with_terminal(
                &multipart_frames(include_output_index),
                &["vu ", "v", "if"],
                2,
            );
        }
    }

    #[test]
    fn chat_final_single_part_accepts_snapshot_without_content_index() {
        for snapshot in [
            json!({"type":"response.output_text.done","output_index":0,"text":"vif"}),
            json!({"type":"response.output_text.done","text":"vif"}),
        ] {
            let frames = snapshot_address_frames([
                json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"v"}),
                snapshot,
                terminal_with_output(&[]),
            ]);
            assert_buffered_parts(&frames, "vif");
            assert_live_parts(&frames, &["v", "if"]);
        }
    }

    fn conflicting_content_index_frames(include_item_done: bool) -> Vec<Bytes> {
        let deltas = [
            json!({"type":"response.output_text.delta","output_index":0,"item_id":"msg_fixture","delta":"d"}),
            json!({"type":"response.output_text.delta","output_index":0,"item_id":"msg_fixture","content_index":1,"delta":"é"}),
        ];
        let item = json!({"type":"message","id":"msg_fixture","role":"assistant","content":[
            {"type":"output_text","text":"déjà"}
        ]});
        let item_done = json!({"type":"response.output_item.done","output_index":0,"item":item});
        snapshot_address_frames(
            deltas
                .into_iter()
                .chain(include_item_done.then_some(item_done))
                .chain([terminal_with_output(&[item])]),
        )
    }

    #[test]
    fn chat_snapshot_address_buffered_terminal_respects_confirmed_content_index() {
        for include_item_done in [true, false] {
            assert_buffered_parts(&conflicting_content_index_frames(include_item_done), "dé");
        }
    }

    #[test]
    fn chat_snapshot_address_live_terminal_respects_confirmed_content_index() {
        for include_item_done in [true, false] {
            assert_live_parts(
                &conflicting_content_index_frames(include_item_done),
                &["d", "é"],
            );
        }
    }

    fn later_item_frames() -> [Vec<Bytes>; 2] {
        let delta = json!({"type":"response.output_text.delta","output_index":0,"item_id":"msg_first","delta":"déjà "});
        let next = json!({"type":"message","id":"msg_next","role":"assistant","content":[
            {"type":"refusal","refusal":"not text"}, {"type":"output_text","text":"vu"}
        ]});
        [
            json!({"type":"response.output_item.done","output_index":1,"item":next}),
            json!({"type":"response.output_text.done","output_index":1,"item_id":"msg_next","content_index":1,"text":"vu"}),
        ].map(|snapshot| snapshot_address_frames([
            delta.clone(), snapshot, terminal_with_output(&[]),
        ]))
    }

    #[test]
    fn chat_snapshot_address_buffered_accepts_explicit_later_item() {
        for frames in later_item_frames() {
            assert_buffered_parts(&frames, "déjà vu");
        }
    }

    #[test]
    fn chat_snapshot_address_live_accepts_explicit_later_item() {
        for frames in later_item_frames() {
            assert_live_parts(&frames, &["déjà ", "vu"]);
        }
    }

    #[test]
    fn chat_snapshot_address_terminal_recovers_ordered_text() {
        let first = json!({"type":"message","id":"msg_first","role":"assistant","content":[
            {"type":"refusal","refusal":"not text"}, {"type":"output_text","text":"déjà "}
        ]});
        let next = json!({"type":"message","id":"msg_next","role":"assistant","content":[
            {"type":"output_text","text":"vu"}
        ]});
        let terminal = terminal_with_output(&[first, next]);
        let frames = snapshot_address_frames([
            json!({"type":"response.output_text.delta","output_index":0,"item_id":"msg_first","delta":"d"}),
            json!({"type":"response.output_text.delta","output_index":0,"item_id":"msg_first","content_index":1,"delta":"é"}),
            terminal.clone(),
        ]);
        assert_buffered_parts(&frames, "déjà vu");
        assert_live_parts_with_terminal(&frames, &["d", "é", "jà vu"], 2);

        let frames = snapshot_address_frames([terminal]);
        assert_buffered_parts(&frames, "déjà vu");
        assert_live_parts_with_terminal(&frames, &["déjà vu"], 0);
    }

    fn terminal_prefix_delta() -> Value {
        json!({"type":"response.output_text.delta","output_index":1,"item_id":"msg_next","content_index":0,"delta":"é"})
    }

    fn terminal_prefix_item(id: &str, text: &str) -> Value {
        json!({"type":"message","id":id,"role":"assistant","content":[
            {"type":"output_text","text":text}
        ]})
    }

    fn assert_terminal_prefix(
        prefix: &str,
        delta: Value,
        output: &[Value],
        expected: &str,
        suffix: Option<&str>,
    ) {
        let chunk = delta["delta"].as_str().unwrap().to_owned();
        let frames = snapshot_address_frames([
            json!({"type":"response.output_text.delta","delta":prefix}),
            delta,
            terminal_with_output(output),
        ]);
        assert_buffered_parts(&frames, expected);
        let mut parts = vec![prefix, &chunk];
        parts.extend(suffix);
        assert_live_parts_with_terminal(&frames, &parts, 2);
    }

    fn earlier_item_prefix_frames() -> Vec<Bytes> {
        snapshot_address_frames([
            json!({"type":"response.output_text.delta","delta":"d"}),
            terminal_prefix_delta(),
            terminal_with_output(&[
                terminal_prefix_item("msg_first", "d"),
                terminal_prefix_item("msg_next", "éjà"),
            ]),
        ])
    }

    #[test]
    fn chat_terminal_prefix_in_earlier_item_buffered() {
        assert_buffered_parts(&earlier_item_prefix_frames(), "déjà");
    }

    #[test]
    fn chat_terminal_prefix_in_earlier_item_live() {
        assert_live_parts_with_terminal(&earlier_item_prefix_frames(), &["d", "é", "jà"], 2);
    }

    #[test]
    fn chat_terminal_prefix_ignores_partial_snapshot_until_item_boundary_is_known() {
        let partial = terminal_prefix_item("msg_next", "début");
        let frames = snapshot_address_frames([
            json!({"type":"response.output_text.delta","delta":"d"}),
            terminal_prefix_delta(),
            json!({"type":"response.output_item.done","output_index":1,"item":partial}),
            terminal_with_output(&[
                terminal_prefix_item("msg_first", "d"),
                terminal_prefix_item("msg_next", "éjà"),
            ]),
        ]);
        assert_buffered_parts(&frames, "déjà");
        assert_live_parts_with_terminal(&frames, &["d", "é", "jà"], 2);
    }

    #[test]
    fn chat_terminal_prefix_starts_in_same_item() {
        assert_terminal_prefix(
            "d",
            terminal_prefix_delta(),
            &[
                json!({"type":"reasoning","id":"rs_first"}),
                terminal_prefix_item("msg_next", "déjà"),
            ],
            "déjà",
            Some("jà"),
        );
        assert_terminal_prefix(
            "vu d",
            terminal_prefix_delta(),
            &[
                terminal_prefix_item("msg_first", "vu "),
                terminal_prefix_item("msg_next", "déjà"),
            ],
            "vu déjà",
            Some("jà"),
        );
    }

    #[test]
    fn chat_terminal_prefix_resolves_earlier_parts_and_missing_content_index() {
        let first = terminal_prefix_item("msg_first", "vu ");
        let mut next = terminal_prefix_item("msg_next", "");
        next["content"] = json!([
            {"type":"output_text","text":"d"},
            {"type":"output_text","text":"éjà"}
        ]);
        let mut delta = terminal_prefix_delta();
        delta["content_index"] = json!(1);
        assert_terminal_prefix(
            "vu d",
            delta.clone(),
            &[first.clone(), next.clone()],
            "vu déjà",
            Some("jà"),
        );
        delta.as_object_mut().unwrap().remove("content_index");
        assert_terminal_prefix("vu d", delta, &[first, next], "vu déjà", Some("jà"));
    }

    #[test]
    fn chat_terminal_prefix_in_earlier_part_of_first_item() {
        let mut item = terminal_prefix_item("msg_next", "");
        item["content"] = json!([
            {"type":"output_text","text":"d"},
            {"type":"output_text","text":"éjà"}
        ]);
        let mut delta = terminal_prefix_delta();
        delta["output_index"] = json!(0);
        delta["content_index"] = json!(1);
        assert_terminal_prefix("d", delta.clone(), &[item.clone()], "déjà", Some("jà"));

        item["content"][0]["text"] = json!("x");
        assert_terminal_prefix("d", delta, &[item], "dé", None);
    }

    #[test]
    fn chat_partial_snapshot_extends_a_later_part_with_a_known_start() {
        let frames = snapshot_address_frames([
            json!({"type":"response.output_text.delta","delta":"d"}),
            json!({"type":"response.output_text.delta","output_index":0,"content_index":1,"delta":"éjà "}),
            json!({"type":"response.output_text.delta","output_index":0,"content_index":2,"delta":"v"}),
            // Without a part index this may be a late snapshot of part 1.
            json!({"type":"response.output_text.done","output_index":0,"text":"wrong part"}),
            json!({"type":"response.output_text.done","output_index":0,"text":"vu from the wrong part"}),
            json!({"type":"response.output_text.done","output_index":0,"content_index":2,"text":"vu"}),
            json!({"type":"response.output_text.delta","output_index":1,"content_index":0,"delta":"!"}),
            terminal_with_output(&[]),
        ]);
        assert_buffered_parts(&frames, "déjà vu!");
        assert_live_parts_with_terminal(&frames, &["d", "éjà ", "v", "u", "!"], 5);
    }

    #[test]
    fn chat_terminal_prefix_respects_confirmed_content_index_and_item_id() {
        let first = terminal_prefix_item("msg_first", "d");
        let mut content_conflict = terminal_prefix_item("msg_next", "!");
        content_conflict["content"] = json!([
            {"type":"output_text","text":"éjà"},
            {"type":"output_text","text":"!"}
        ]);
        let mut delta = terminal_prefix_delta();
        delta["content_index"] = json!(1);
        assert_terminal_prefix("d", delta, &[first.clone(), content_conflict], "dé", None);
        assert_terminal_prefix(
            "d",
            terminal_prefix_delta(),
            &[first, terminal_prefix_item("msg_other", "éjà")],
            "dé",
            None,
        );
    }

    #[test]
    fn chat_terminal_prefix_preserves_first_address_after_later_item() {
        let next_delta = json!({"type":"response.output_text.delta","output_index":2,"content_index":0,"delta":"v"});
        for (middle, expected, parts) in [
            ("é ", "dé vu", vec!["d", "é ", "v", "u"]),
            (" ", "dé v", vec!["d", "é ", "v"]),
        ] {
            let first = if middle == " " { "dé" } else { "d" };
            let mut delta = terminal_prefix_delta();
            delta["delta"] = json!("é ");
            let frames = snapshot_address_frames([
                json!({"type":"response.output_text.delta","delta":"d"}),
                delta,
                next_delta.clone(),
                terminal_with_output(&[
                    terminal_prefix_item("msg_first", first),
                    terminal_prefix_item("msg_next", middle),
                    terminal_prefix_item("msg_last", "vu"),
                ]),
            ]);
            assert_buffered_parts(&frames, expected);
            assert_live_parts_with_terminal(&frames, &parts, 3);
        }
    }

    #[test]
    fn chat_snapshot_address_terminal_respects_confirmed_item_id() {
        let delta = json!({"type":"response.output_text.delta","output_index":0,"item_id":"msg_fixture","content_index":0,"delta":"dé"});
        let item = json!({"type":"message","id":"msg_other","role":"assistant","content":[
            {"type":"output_text","text":"déjà"}
        ]});
        let frames = snapshot_address_frames([delta, terminal_with_output(&[item])]);
        assert_buffered_parts(&frames, "dé");
        assert_live_parts(&frames, &["dé"]);
    }

    #[tokio::test]
    async fn chat_terminal_first_failure_never_recovers_snapshot_text() {
        let wire = Bytes::from(format!("{FAILED}\n\n{DELTA}\n\n{TERMINAL}\n\n"));
        let error = aggregate_sse(&wire, "fixture-model").unwrap_err();
        assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
        let chunks = stream_events(vec![wire]).await;
        assert_eq!(chunks, [error.value()]);
    }

    #[test]
    fn chat_registered_item_recovers_each_snapshot_suffix_once() {
        let frames: Vec<_> = [
            json!({"type":"response.output_item.added","output_index":2,"item":{"id":"msg_fixture","type":"message","role":"assistant"}}),
            json!({"type":"response.output_text.delta","item_id":"msg_fixture","content_index":0,"delta":"dé"}),
            json!({"type":"response.output_text.done","item_id":"msg_fixture","output_index":2,"content_index":0,"text":"déjà "}),
            json!({"type":"response.output_text.delta","item_id":"msg_fixture","content_index":2,"delta":"v"}),
            json!({"type":"response.output_item.done","item":{"id":"msg_fixture","type":"message","role":"assistant","content":[
                {"type":"output_text","text":"déjà "}, {"type":"refusal","refusal":"not text"}, {"type":"output_text","text":"vu"}
            ]}}),
        ]
        .into_iter()
        .map(|event| encode_sse_event(None, &event.to_string()))
        .chain([format!("{TERMINAL}\n\n").into_bytes()])
        .collect();

        let mut live = mock_stream(Vec::new());
        for chunk in &frames[..2] {
            live.observe_chunk(chunk);
        }
        assert_eq!(live.output.len(), 2, "role and delta must arrive early");
        assert!(!live.ended);
        for chunk in &frames[2..] {
            live.observe_chunk(chunk);
        }
        let chunks = response_events(
            &live
                .output
                .iter()
                .flat_map(|frame| frame.iter())
                .copied()
                .collect::<Vec<_>>(),
        );
        let buffered = aggregate_sse(&frames.concat(), "fixture-model").unwrap();
        assert_eq!(buffered["choices"][0]["message"]["content"], "déjà vu");
        assert_eq!(buffered["id"], "chatcmpl-chat_fixture");
        assert_eq!(
            chunks[0]["choices"][0]["delta"],
            json!({"role":"assistant"})
        );
        assert!(chunks.iter().all(|chunk| chunk["id"] == chunks[0]["id"]));
        let content: Vec<_> = chunks
            .iter()
            .filter_map(|chunk| chunk["choices"][0]["delta"]["content"].as_str())
            .collect();
        assert_eq!(content, ["dé", "jà ", "v", "u"]);
        assert_eq!(
            chunks.last().unwrap()["choices"][0]["finish_reason"],
            "stop"
        );
        assert_eq!(chunks.last().unwrap()["usage"], buffered["usage"]);
        assert_eq!(buffered["usage"]["total_tokens"], 5);
    }

    #[tokio::test]
    async fn chat_accepts_mixed_line_endings_across_chunk_boundaries() {
        let prefix = format!(": fixture\r\n{DELTA}\n\r\n");
        let mut live = mock_stream(Vec::new());
        for byte in prefix.as_bytes().chunks(1) {
            live.observe_chunk(byte);
        }
        assert_eq!(
            live.output.len(),
            2,
            "mixed frame must emit before later input"
        );
        let wire = Bytes::from(format!("{prefix}{TERMINAL}\r\n\n"));
        let chunks = stream_events((0..wire.len()).map(|i| wire.slice(i..i + 1)).collect()).await;
        let buffered = aggregate_sse(&wire, "fixture-model").unwrap();
        assert_eq!(buffered["choices"][0]["message"]["content"], "dé");
        assert_eq!(chunks[1]["choices"][0]["delta"]["content"], "dé");
        assert_eq!(chunks[2]["choices"][0]["finish_reason"], "stop");
    }

    #[tokio::test]
    async fn chat_requires_a_complete_terminal_frame() {
        for ending in ["\n\n", "\n", ""] {
            let wire = Bytes::from(format!("{DELTA}\n\n{TERMINAL}{ending}"));
            let chunks = stream_events(vec![wire.clone()]).await;
            let buffered = aggregate_sse(&wire, "fixture-model");
            assert_eq!(chunks[1]["choices"][0]["delta"]["content"], "dé");
            if ending == "\n\n" {
                assert_eq!(buffered.unwrap()["choices"][0]["finish_reason"], "stop");
                assert_eq!(chunks[2]["choices"][0]["finish_reason"], "stop");
            } else {
                let error = buffered.expect_err("missing blank line is not completion");
                assert_eq!(error.status, StatusCode::BAD_GATEWAY);
                assert_eq!(chunks[2]["error"]["message"], error.message);
            }
        }
    }

    #[tokio::test]
    async fn chat_final_empty_completion_cannot_be_repaired_by_late_delta() {
        let wire = Bytes::from(format!("{TERMINAL}\n\n{DELTA}\n\n"));
        let chunks = stream_events(vec![wire.clone()]).await;
        let error = aggregate_sse(&wire, "fixture-model").unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_GATEWAY);
        assert_eq!(error.message, "Codex completed without output text");
        assert_eq!(chunks, [error.value()]);
    }

    #[test]
    fn chat_final_buffered_keeps_text_and_metadata_at_first_completion() {
        let frames = snapshot_address_frames([
            json!({"type":"response.output_text.delta","delta":"dé"}),
            terminal_with_output(&[]),
            json!({"type":"response.output_text.delta","delta":" later"}),
            json!({"type":"response.done","response":{
                "id":"resp_late","status":"completed","usage":{"input_tokens":9,"output_tokens":8}
            }}),
        ]);
        assert_buffered_parts(&frames, "dé");
    }

    fn assert_rejects_malformed_buffered_tail(event: Value, message: &str) {
        let terminal = terminal_with_output(&[terminal_prefix_item("msg_fixture", "dé")]);
        let wire = snapshot_address_frames([terminal, event]).concat();
        // Without the final LF there is no blank line to dispatch the tail.
        let partial = aggregate_sse(&wire[..wire.len() - 1], "fixture-model").unwrap();
        assert_eq!(partial["choices"][0]["message"]["content"], "dé");

        let error = aggregate_sse(&wire, "fixture-model").expect_err("malformed complete tail");
        assert_eq!(error.status, StatusCode::BAD_GATEWAY);
        assert_eq!(error.message, message);
    }

    #[test]
    fn chat_final_buffered_rejects_malformed_late_delta() {
        for event in [
            json!({"type":"response.output_text.delta"}),
            json!({"type":"response.output_text.delta","delta":1}),
        ] {
            assert_rejects_malformed_buffered_tail(
                event,
                "Codex output-text delta did not contain text",
            );
        }
    }

    #[test]
    fn chat_final_buffered_rejects_malformed_late_done() {
        assert_rejects_malformed_buffered_tail(
            json!({"type":"response.done"}),
            "Codex completion event did not contain a response",
        );
    }

    #[test]
    fn chat_final_buffered_keeps_typed_failure_after_empty_completion() {
        let wire = format!("{TERMINAL}\n\n{DELTA}\n\n{FAILED}\n\n");
        let error = aggregate_sse(wire.as_bytes(), "fixture-model").unwrap_err();
        assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(error.kind, "request_too_large");
        assert_eq!(error.message, "input exceeds context window");
    }

    #[tokio::test]
    async fn chat_buffered_validates_complete_frames_after_completion_without_delaying_live() {
        let prefix = format!("{DELTA}\n\n{TERMINAL}\n\n");
        let unfinished = format!("{prefix}{FAILED}\n");
        assert_eq!(
            aggregate_sse(unfinished.as_bytes(), "fixture-model").unwrap()["choices"][0]["message"]
                ["content"],
            "dé"
        );

        let wire = Bytes::from(format!("{unfinished}\n"));
        let mut live = mock_stream(Vec::new());
        let first = wire.clone();
        live.upstream = Box::pin(futures_util::stream::iter([Ok(first)]).chain(
            futures_util::stream::poll_fn(|_| {
                panic!("live must not poll upstream again after completion")
            }),
        ));
        let mut state = Some(live);
        let mut body = Vec::new();
        while let Some((frame, next)) = next_frame(state).await {
            body.extend_from_slice(&frame.unwrap());
            state = next;
        }
        let chunks = response_events(&body);
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[2]["choices"][0]["finish_reason"], "stop");

        let error = aggregate_sse(&wire, "fixture-model").unwrap_err();
        assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(error.kind, "request_too_large");
        assert_eq!(error.message, "input exceeds context window");
    }

    #[tokio::test]
    async fn chat_keeps_valid_prefix_before_malformed_event() {
        let wire = Bytes::from(format!("{DELTA}\n\ndata: not-json\n\n{TERMINAL}\n\n"));
        let chunks = stream_events(vec![wire.clone()]).await;
        let error = aggregate_sse(&wire, "fixture-model").unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_GATEWAY);
        assert!(error.message.contains("JSON"));
        assert_eq!(chunks[1]["choices"][0]["delta"]["content"], "dé");
        assert_eq!(chunks[2]["error"]["message"], error.message);
        assert_eq!(chunks.len(), 3);
    }

    #[tokio::test]
    async fn chat_rejects_an_oversized_frame() {
        // One comment line just over the parser's per-frame limit.
        let mut wire = format!("{DELTA}\n\n: ").into_bytes();
        let comment = wire.len();
        wire.resize(comment + 8 * 1024 * 1024, b' ');
        wire.extend_from_slice(format!("\n\n{TERMINAL}\n\n").as_bytes());
        let wire = Bytes::from(wire);
        let chunks = stream_events(
            (0..wire.len())
                .step_by(256 * 1024)
                .map(|i| wire.slice(i..(i + 256 * 1024).min(wire.len())))
                .collect(),
        )
        .await;
        let error = aggregate_sse(&wire, "fixture-model").expect_err("oversized SSE frame");
        assert_eq!(error.status, StatusCode::BAD_GATEWAY);
        assert!(error.message.contains("size limit"));
        assert_eq!(chunks[1]["choices"][0]["delta"]["content"], "dé");
        assert_eq!(chunks[2]["error"]["message"], error.message);
        assert_eq!(chunks.len(), 3);
    }
}
