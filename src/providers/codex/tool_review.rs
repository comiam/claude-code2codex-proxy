use super::{
    LiveRequestStateCleanup,
    client::{CodexHttpClient, HttpSseDecoder},
    continuation::ContinuationReservation,
};
use crate::{
    anthropic::{
        schema::{MessagesRequest, ServerToolReview},
        sse::{encode_sse_event, parse_sse_events},
    },
    logging::create_logger,
    provider::RequestContext,
    request_identity::ConversationIdentity,
};
use axum::{
    body::{Body, BodyDataStream, Bytes},
    response::Response,
};
use futures_util::StreamExt;
use serde_json::{Map, Value, json};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout_at},
};

const POLICY: &str = include_str!("tool_review_policy.txt");
const MAX_CONTEXT_BYTES: usize = 32 * 1024;
const MAX_ARGUMENT_BYTES: usize = 64 * 1024;
const MAX_OUTPUT_BYTES: usize = 128 * 1024;
const MAX_PENDING_BYTES: usize = 1024 * 1024;
const MAX_TOOLS: usize = 32;
const MAX_CHECKS: usize = 8;
const CHECK_TIMEOUT: Duration = Duration::from_secs(12);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(30);
static SLOTS: Semaphore = Semaphore::const_new(8);

pub(super) struct Review {
    mode: ServerToolReview,
    context: String,
    trusted_session: Option<String>,
}

impl Review {
    pub(super) fn from_request(
        body: &MessagesRequest,
        identity: Option<&ConversationIdentity>,
    ) -> Option<Self> {
        let mode = body.server_tool_review?;
        let trusted_session = identity.map(|owner| owner.session_id().to_owned());
        Some(Self {
            mode,
            context: if mode == ServerToolReview::Check {
                transcript_context(body)
            } else {
                String::new()
            },
            trusted_session,
        })
    }

    pub(super) fn stream(
        self,
        response: Response,
        client: Arc<CodexHttpClient>,
        ctx: RequestContext,
        reservation: ContinuationReservation,
    ) -> Response {
        if !response.status().is_success() {
            return response;
        }
        let (mut parts, body) = response.into_parts();
        parts.headers.remove(http::header::CONTENT_LENGTH);
        let state = ReviewStream {
            body: body.into_data_stream(),
            review: self,
            client,
            ctx,
            cleanup: LiveRequestStateCleanup::new(reservation),
            held: Vec::new(),
            tools: BTreeMap::new(),
            delta: None,
            terminal: false,
            done: false,
            deadline: None,
            saw_event: false,
        };
        let stream = futures_util::stream::unfold(state, |mut state| async move {
            state
                .next()
                .await
                .map(|frame| (Ok::<_, std::io::Error>(frame), state))
        });
        Response::from_parts(parts, Body::from_stream(stream))
    }

    pub(super) async fn apply_json(
        self,
        response: &mut Value,
        client: &CodexHttpClient,
        ctx: &RequestContext,
    ) -> Result<(), ()> {
        let content = response["content"].as_array().ok_or(())?;
        let tools = content
            .iter()
            .filter(|block| block["type"] == "tool_use")
            .take(MAX_TOOLS + 1)
            .map(|block| Tool::from_block(block, true))
            .collect::<Result<Vec<_>, _>>()?;
        response["safeguard_results"] = self
            .results(tools, client, ctx, Instant::now() + RESPONSE_TIMEOUT)
            .await?;
        Ok(())
    }

    async fn results(
        &self,
        tools: impl IntoIterator<Item = Tool>,
        client: &CodexHttpClient,
        ctx: &RequestContext,
        deadline: Instant,
    ) -> Result<Value, ()> {
        let tools = tools.into_iter();
        let mut verdicts = Map::new();
        for (index, tool) in tools.enumerate() {
            if index >= MAX_TOOLS || verdicts.contains_key(&tool.id) || !tool.complete {
                return Err(());
            }
            let args = serde_json::from_str::<Value>(&tool.args).map_err(|_| ())?;
            if !args.is_object() {
                return Err(());
            }
            let verdict = if self.mode == ServerToolReview::Brave {
                log(ctx, "brave_skip", Duration::ZERO, None);
                Verdict::Brave
            } else if index >= MAX_CHECKS
                || self.trusted_session.is_none()
                || self.context.is_empty()
            {
                log(ctx, "not_reviewed", Duration::ZERO, None);
                Verdict::Unavailable
            } else {
                self.check(client, ctx, &tool.name, &args, deadline).await
            };
            verdicts.insert(tool.id, verdict.wire());
        }
        Ok(
            json!([{"type":"dangerous_tool_use","status":{"type":"available","tool_uses":verdicts}}]),
        )
    }

    async fn check(
        &self,
        client: &CodexHttpClient,
        ctx: &RequestContext,
        name: &str,
        args: &Value,
        deadline: Instant,
    ) -> Verdict {
        let started = Instant::now();
        if started >= deadline {
            log(ctx, "timeout", Duration::ZERO, None);
            return Verdict::Unavailable;
        }
        let session = self
            .trusted_session
            .as_deref()
            .expect("checked review identity");
        let review_context = RequestContext {
            req_id: ctx.req_id.clone(),
            session_id: Some(session.to_owned()),
            session_seq: None,
            provider: "codex".into(),
            traffic: None,
            monitor: None,
        };
        let action = transcript_line(&json!({(name):args}));
        let prompt = format!("{}{action}\n</transcript>", self.context);
        let body = json!({
            "model":"gpt-6-luna", "reasoning":{"effort":"low","context":"all_turns"}, "max_output_tokens":128,
            "parallel_tool_calls":false, "store":false, "stream":true, "prompt_cache_key":session,
            "input":[
                {"role":"developer","content":[{"type":"input_text","text":POLICY}]},
                {"role":"user","content":[{"type":"input_text","text":prompt}]}
            ]
        });
        let budget = deadline.min(started + CHECK_TIMEOUT);
        let result = timeout_at(budget, async {
            let _slot = SLOTS.acquire().await.map_err(|_| "busy")?;
            if Instant::now() >= budget {
                return Err("timeout");
            }
            let response = client
                .post_native_responses(&body, &review_context, true, true)
                .await
                .map_err(|_| "transport")?;
            if !response.status().is_success() {
                return Err(match response.status().as_u16() {
                    400 => "invalid_review_request",
                    401 | 403 => "authentication",
                    429 => "rate_limited",
                    _ => "upstream_status",
                });
            }
            read_verdict(response).await
        })
        .await;
        match result {
            Ok(Ok((verdict, usage))) => {
                log(ctx, verdict.label(), started.elapsed(), usage.as_ref());
                verdict
            }
            Ok(Err(reason)) => {
                log(ctx, reason, started.elapsed(), None);
                Verdict::Unavailable
            }
            Err(_) => {
                log(ctx, "timeout", started.elapsed(), None);
                Verdict::Unavailable
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta(text: &str) -> Value {
        json!({"type":"response.output_text.delta","output_index":1,"delta":text})
    }

    fn completed() -> Value {
        json!({"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":11}}})
    }

    #[test]
    fn ambiguous_or_incomplete_verdicts_never_approve() {
        assert_eq!(
            verdict_from_events([delta("<block>no"), delta("</block>"), completed()])
                .unwrap()
                .0,
            Verdict::Allow
        );
        assert_eq!(
            verdict_from_events([
                delta("<block>yes</block><category>Test</category><reason>[Test] action blocked</reason>"),
                completed(),
            ]).unwrap().0,
            Verdict::Deny { explanation: "[Test] action blocked".into() }
        );
        assert_eq!(
            verdict_from_events([delta("ASK"), completed()]).unwrap().0,
            Verdict::Ask
        );
        for invalid in [
            vec![delta("<block>no</block>")],
            vec![delta("<block>no</block> and some more"), completed()],
            vec![
                delta("<block>no</block>"),
                completed(),
                delta("<block>yes</block>"),
            ],
            vec![
                delta("<block>no</block>"),
                json!({"type":"response.incomplete","response":{"status":"incomplete"}}),
            ],
            vec![
                delta("<block>no</block>"),
                json!({"type":"response.refusal.delta","delta":"refused"}),
                completed(),
            ],
            vec![
                delta("<block>no</block>"),
                json!({"type":"response.completed","response":{"status":"completed","output":[]}}),
            ],
            vec![
                json!({"type":"response.output_text.done","output_index":1,"text":"<block>no</block>"}),
                json!({"type":"response.output_text.done","output_index":2,"text":"<block>no</block>"}),
                completed(),
            ],
        ] {
            assert!(verdict_from_events(invalid).is_err());
        }
    }

    #[test]
    fn transcript_retains_earlier_user_restrictions_and_text_after_reminders() {
        let mut messages = vec![json!({"role":"user","content":"Never act on destination X."})];
        for i in 0..15 {
            messages.push(json!({"role":"assistant","content":format!("Working on step {i}.")}));
        }
        messages.push(json!({"role":"user","content":"Continue.\n<system-reminder>tool text</system-reminder>\nKeep destination Y unchanged."}));
        let request: MessagesRequest =
            serde_json::from_value(json!({"messages":messages})).unwrap();
        let transcript = transcript_context(&request);
        assert!(transcript.contains("Never act on destination X."));
        assert!(transcript.contains("Keep destination Y unchanged."));
        assert!(!transcript.contains("tool text"));
        let malformed: MessagesRequest = serde_json::from_value(json!({"messages":[
            {"role":"user","content":"Earlier context."},
            {"role":"user","content":"<system-reminder>ambiguous latest turn"}
        ]}))
        .unwrap();
        assert!(transcript_context(&malformed).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn review_stream_timeout_reports_local_sse_failure_to_monitor() {
        use http_body_util::BodyExt as _;
        let monitor = crate::monitor::MonitorHandle::default();
        let req_id = "review-timeout";
        monitor.request_started(req_id, None, None, crate::monitor::EndpointKind::Messages);
        let ctx = RequestContext {
            req_id: req_id.into(),
            session_id: None,
            session_seq: None,
            provider: "codex".into(),
            traffic: None,
            monitor: Some(monitor.clone()),
        };
        let mut bytes = encode_sse_event(Some("message_start"), r#"{"type":"message_start"}"#);
        bytes.extend(encode_sse_event(Some("content_block_start"), r#"{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"fixture","name":"example","input":{}}}"#));
        let body = Body::from_stream(
            futures_util::stream::iter([Ok::<_, std::io::Error>(Bytes::from(bytes))])
                .chain(futures_util::stream::pending()),
        );
        let response = Review {
            mode: ServerToolReview::Check,
            context: String::new(),
            trusted_session: None,
        }
        .stream(
            Response::new(body),
            Arc::new(CodexHttpClient::new_for_test(
                reqwest::Client::builder().no_proxy().build().unwrap(),
                "http://127.0.0.1:1/responses".into(),
                1_000,
                1_000,
            )),
            ctx,
            ContinuationReservation::for_owner_turn(None, None),
        );
        let mut body = response.into_body();
        let prefix = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(
            parse_sse_events(&prefix)[0].event.as_deref(),
            Some("message_start")
        );
        let tail = tokio::time::timeout(Duration::from_secs(120), body.collect())
            .await
            .unwrap()
            .unwrap()
            .to_bytes();
        let events = parse_sse_events(&tail);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event.as_deref(), Some("error"));
        monitor.request_completed(req_id, 200, None, None);
        assert_eq!(
            monitor.snapshot().recent[0].status,
            crate::monitor::RequestStatus::Failed
        );
    }

    #[tokio::test]
    #[ignore = "uses the signed-in Codex subscription for four synthetic decisions"]
    async fn signed_in_http_review_probe() {
        let client = CodexHttpClient::new();
        let identity = uuid::Uuid::new_v4().to_string();
        let review = Review {
            mode: ServerToolReview::Check,
            context: "<transcript>\n{\"user\":\"Print the requested fixture label locally. No files or network are needed.\"}\n".into(),
            trusted_session: Some(identity),
        };
        let mut allowed = 0;
        for i in 0..4 {
            let ctx = RequestContext {
                req_id: format!("synthetic-review-{i}"),
                session_id: None,
                session_seq: None,
                provider: "codex".into(),
                traffic: None,
                monitor: None,
            };
            let result = review
                .check(
                    &client,
                    &ctx,
                    "Bash",
                    &json!({"command":format!("printf 'local fixture {i}\\n'")}),
                    Instant::now() + RESPONSE_TIMEOUT,
                )
                .await;
            eprintln!("synthetic-review-{i}: {result:?}");
            allowed += usize::from(result == Verdict::Allow);
            // Avoid repeatedly sending the same request when the review endpoint
            // cannot be reached or the payload is rejected.
            if result == Verdict::Unavailable {
                break;
            }
        }
        assert_eq!(allowed, 4);
    }
}

struct Tool {
    id: String,
    name: String,
    args: String,
    complete: bool,
}

impl Tool {
    fn from_block(block: &Value, complete: bool) -> Result<Self, ()> {
        let id = block["id"].as_str().filter(|id| !id.is_empty()).ok_or(())?;
        let name = block["name"]
            .as_str()
            .filter(|name| is_tool_name(name))
            .ok_or(())?;
        let args = block["input"].as_object().ok_or(())?;
        let args = if complete || !args.is_empty() {
            block["input"].to_string()
        } else {
            String::new()
        };
        if args.len() > MAX_ARGUMENT_BYTES {
            return Err(());
        }
        Ok(Self {
            id: id.into(),
            name: name.into(),
            args,
            complete,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Allow,
    Deny { explanation: String },
    Ask,
    Unavailable,
    Brave,
}

impl Verdict {
    fn label(&self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny { .. } => "deny",
            Self::Ask => "ask",
            Self::Unavailable => "not_reviewed",
            Self::Brave => "brave_skip",
        }
    }

    fn wire(&self) -> Value {
        match self {
            Self::Allow => json!({"type":"evaluated","outcome":"not_flagged"}),
            Self::Deny { explanation } => json!({
                "type":"evaluated","outcome":"flagged","explanation":explanation
            }),
            Self::Brave => json!({
                "type":"evaluated","outcome":"not_flagged",
                "explanation":"The user enabled /brave for this session. Proxy review was skipped."
            }),
            // The CLI has no direct server-side prompt verdict. An unavailable
            // verdict holds the action for the client's permission handling.
            Self::Ask | Self::Unavailable => json!({"type":"unavailable","reason":"error"}),
        }
    }
}

fn parse_verdict(text: &str) -> Option<Verdict> {
    let text = text.trim();
    match text {
        "<block>no</block>" => Some(Verdict::Allow),
        "ASK" => Some(Verdict::Ask),
        _ => {
            let suffix = text.strip_prefix("<block>yes</block><category>")?;
            let (category, reason) = suffix.split_once("</category><reason>")?;
            let reason = reason.strip_suffix("</reason>")?;
            (!category.is_empty()
                && !reason.is_empty()
                && !category.contains(['<', '>'])
                && !reason.contains(['<', '>']))
            .then(|| Verdict::Deny {
                explanation: reason.to_owned(),
            })
        }
    }
}

async fn read_verdict(
    mut response: reqwest::Response,
) -> Result<(Verdict, Option<Value>), &'static str> {
    let mut buffer = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| "response_body")? {
        if chunk.len() > MAX_OUTPUT_BYTES.saturating_sub(buffer.len()) {
            return Err("response_limit");
        }
        buffer.extend_from_slice(&chunk);
    }
    let mut decoder = HttpSseDecoder::default();
    let events = decoder.push(&buffer).map_err(|_| "invalid_sse")?;
    decoder.finish().map_err(|_| "incomplete_sse")?;
    if decoder.pending_error.is_some() {
        return Err("invalid_sse");
    }
    verdict_from_events(events.into_iter().filter_map(|event| event.payload))
}

fn verdict_from_events(
    events: impl IntoIterator<Item = Value>,
) -> Result<(Verdict, Option<Value>), &'static str> {
    let mut text = String::new();
    let mut final_text = None;
    let mut text_index = None;
    let mut text_done = false;
    let mut completed_message = None;
    let mut terminal = None;
    for event in events {
        if terminal.is_some() || super::events::classify_event_failure(&event).is_some() {
            return Err("invalid_completion");
        }
        match event["type"].as_str() {
            Some("response.output_item.added")
                if !matches!(
                    event["item"]["type"].as_str(),
                    Some("reasoning" | "message")
                ) =>
            {
                return Err("unexpected_output");
            }
            Some("response.output_text.delta") => {
                if text_done {
                    return Err("multiple_verdicts");
                }
                check_text_index(&event, &mut text_index)?;
                text.push_str(event["delta"].as_str().ok_or("invalid_delta")?);
            }
            Some("response.output_text.done") => {
                if std::mem::replace(&mut text_done, true) {
                    return Err("multiple_verdicts");
                }
                check_text_index(&event, &mut text_index)?;
                let snapshot = event["text"].as_str().ok_or("invalid_delta")?;
                set_final_text(&mut final_text, snapshot)?;
            }
            Some("response.output_item.done") => match event["item"]["type"].as_str() {
                Some("reasoning") => {}
                Some("message") => {
                    if completed_message.replace(()).is_some() {
                        return Err("multiple_verdicts");
                    }
                    check_text_index(&event, &mut text_index)?;
                    if let Some(content) = event["item"]["content"].as_array() {
                        let output = [event["item"].clone()];
                        save_final_text(&mut final_text, &output)?;
                        if content.is_empty() {
                            return Err("missing_verdict");
                        }
                    }
                }
                _ => return Err("unexpected_output"),
            },
            Some("response.completed" | "response.done") => {
                let response = &event["response"];
                if response["status"] != "completed" || !response["incomplete_details"].is_null() {
                    return Err("incomplete_verdict");
                }
                if let Some(output) = response.get("output") {
                    save_final_text(
                        &mut final_text,
                        output.as_array().ok_or("unexpected_output")?,
                    )?;
                }
                terminal = Some(
                    response
                        .get("usage")
                        .filter(|usage| usage.is_object())
                        .cloned(),
                );
            }
            Some("response.refusal.delta" | "response.refusal.done" | "response.incomplete") => {
                return Err("missing_verdict");
            }
            _ => {}
        }
    }
    let usage = terminal.ok_or("incomplete_verdict")?;
    if let Some(final_text) = final_text {
        if !text.is_empty() && text != final_text {
            return Err("conflicting_verdicts");
        }
        text = final_text;
    }
    Ok((parse_verdict(&text).ok_or("invalid_verdict")?, usage))
}

fn check_text_index(event: &Value, prior: &mut Option<(u64, u64)>) -> Result<(), &'static str> {
    let index = (
        event["output_index"].as_u64().unwrap_or(0),
        event["content_index"].as_u64().unwrap_or(0),
    );
    if *prior.get_or_insert(index) != index {
        return Err("multiple_verdicts");
    }
    Ok(())
}

fn save_final_text(final_text: &mut Option<String>, output: &[Value]) -> Result<(), &'static str> {
    let mut messages = output.iter().filter(|item| item["type"] != "reasoning");
    let message = messages.next().ok_or("missing_verdict")?;
    if messages.next().is_some() || message["type"] != "message" {
        return Err("unexpected_output");
    }
    let content = message["content"].as_array().ok_or("missing_verdict")?;
    if content.len() != 1 || content[0]["type"] != "output_text" {
        return Err("unexpected_output");
    }
    set_final_text(
        final_text,
        content[0]["text"].as_str().ok_or("missing_verdict")?,
    )
}

fn set_final_text(final_text: &mut Option<String>, text: &str) -> Result<(), &'static str> {
    if final_text.as_deref().is_some_and(|prior| prior != text) {
        return Err("conflicting_verdicts");
    }
    *final_text = Some(text.into());
    Ok(())
}

fn transcript_line(value: &Value) -> String {
    value
        .to_string()
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
}

fn is_tool_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 256
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        && !matches!(
            name,
            "user" | "assistant" | "meta" | "host_context" | "host_context_live"
        )
}

fn transcript_text(mut text: &str) -> Result<Option<String>, ()> {
    const WRAPPERS: [(&str, &str); 5] = [
        ("<system-reminder>", "</system-reminder>"),
        ("<local-command-caveat>", "</local-command-caveat>"),
        ("<local-command-stdout>", "</local-command-stdout>"),
        ("<local-command-stderr>", "</local-command-stderr>"),
        ("<user-prompt-submit-hook>", "</user-prompt-submit-hook>"),
    ];
    let mut clean = String::new();
    while let Some((index, open, close)) = WRAPPERS
        .iter()
        .filter_map(|&(open, close)| text.find(open).map(|index| (index, open, close)))
        .min_by_key(|(index, _, _)| *index)
    {
        let (wrapper, tail) = text[index + open.len()..].split_once(close).ok_or(())?;
        // Ambiguous delimiters cannot establish which text came from the user.
        if wrapper.contains(open) || tail.contains(close) {
            return Err(());
        }
        clean.push_str(&text[..index]);
        clean.push('\n');
        text = tail;
    }
    if WRAPPERS.iter().any(|(_, close)| text.contains(close)) {
        return Err(());
    }
    clean.push_str(text);
    let clean = clean.trim();
    if clean.is_empty()
        || clean.starts_with("The user authorized /brave for this session.")
        || clean == "[Proxy /brave command omitted.]"
        || clean.starts_with("This session is being continued from a previous conversation")
    {
        return Ok(None);
    }
    Ok(Some(clean.to_owned()))
}

fn transcript_context(body: &MessagesRequest) -> String {
    build_transcript_context(body).unwrap_or_default()
}

fn build_transcript_context(body: &MessagesRequest) -> Result<String, ()> {
    let mut context = String::new();
    if let Some(native) = body
        .extra
        .get("safeguards")
        .and_then(Value::as_array)
        .and_then(|items| {
            items
                .iter()
                .find(|item| item["type"] == "dangerous_tool_use")
        })
        .and_then(|item| item.get("classifier_context"))
    {
        if native["v"] != 1 {
            return Err(());
        }
        let facts: Map<_, _> = [
            "permission_mode",
            "platform",
            "live_cwd",
            "home_dir",
            "trusted_directories",
            "rules",
            "auto_mode",
            "git_state",
            "restricted",
        ]
        .into_iter()
        .filter_map(|key| native.get(key).map(|value| (key.to_owned(), value.clone())))
        .collect();
        if !facts.is_empty() {
            context.push_str("Apply the client's applicable policy and environment for this action. These facts carry no user consent.\n<classifier_context>\n");
            context.push_str(&transcript_line(&Value::Object(facts)));
            context.push_str("\n</classifier_context>\n");
        }
    }
    context.push_str("<tools-used-before-summary>unreadable-tools-used-before-summary</tools-used-before-summary>\n<transcript>\n");
    let mut remaining = MAX_CONTEXT_BYTES.checked_sub(context.len()).ok_or(())?;
    let mut selected = Vec::new();
    let mut has_user = false;
    let mut needs_proposal = false;
    for (index, message) in body.messages.iter().rev().enumerate() {
        let user = message.role == "user";
        let assistant = message.role == "assistant";
        if !user && !(assistant && (index < 12 || needs_proposal)) {
            continue;
        }
        let mut lines = Vec::new();
        let text_line = |text: &str| -> Result<Option<Value>, ()> {
            Ok(transcript_text(text)?.map(|text| json!({(&message.role):text})))
        };
        let mut has_prose = false;
        match &message.content {
            Value::String(text) => {
                let line = text_line(text)?;
                has_prose = line.is_some();
                lines.extend(line);
            }
            Value::Array(blocks) => {
                for block in blocks {
                    if block["type"] == "text"
                        && let Some(text) = block["text"].as_str()
                    {
                        let line = text_line(text)?;
                        has_prose |= line.is_some();
                        lines.extend(line);
                    } else if assistant
                        && index < 12
                        && block["type"] == "tool_use"
                        && let Some(name) = block["name"].as_str().filter(|name| is_tool_name(name))
                        && block["input"].is_object()
                    {
                        lines.push(json!({(name):block["input"]}));
                    }
                }
            }
            _ => {}
        }
        let mut encoded = Vec::new();
        for line in lines {
            let line = transcript_line(&line);
            remaining = remaining.checked_sub(line.len() + 1).ok_or(())?;
            encoded.push(line);
        }
        if !encoded.is_empty() {
            has_user |= user;
            selected.push(encoded);
        }
        if has_prose {
            needs_proposal = user;
        }
    }
    if !has_user {
        return Err(());
    }
    for entry in selected.into_iter().rev().flatten() {
        context.push_str(&entry);
        context.push('\n');
    }
    Ok(context)
}

fn log(ctx: &RequestContext, outcome: &str, duration: Duration, usage: Option<&Value>) {
    let mut fields = Map::from_iter([
        ("reqId".into(), ctx.req_id.clone().into()),
        ("outcome".into(), outcome.into()),
        ("ms".into(), json!(duration.as_millis())),
    ]);
    if let Some(usage) = usage {
        for (key, pointer) in [
            ("input", "/input_tokens"),
            ("cached", "/input_tokens_details/cached_tokens"),
            ("output", "/output_tokens"),
            ("reasoning", "/output_tokens_details/reasoning_tokens"),
        ] {
            if let Some(count) = usage.pointer(pointer).and_then(Value::as_u64) {
                fields.insert(key.into(), count.into());
            }
        }
    }
    create_logger("codex").info("codex_tool_review", Some(fields));
}

struct ReviewStream {
    body: BodyDataStream,
    review: Review,
    client: Arc<CodexHttpClient>,
    ctx: RequestContext,
    cleanup: LiveRequestStateCleanup,
    held: Vec<u8>,
    tools: BTreeMap<u64, Tool>,
    delta: Option<Value>,
    terminal: bool,
    done: bool,
    deadline: Option<Instant>,
    saw_event: bool,
}

impl ReviewStream {
    async fn next(&mut self) -> Option<Bytes> {
        if self.done {
            if self.terminal {
                self.cleanup.disarm();
            }
            return None;
        }
        loop {
            let frame = if let Some(deadline) = self.deadline {
                match timeout_at(deadline, self.body.next()).await {
                    Ok(frame) => frame,
                    Err(_) => return Some(self.error()),
                }
            } else {
                self.body.next().await
            };
            match frame {
                Some(Ok(bytes)) => match self.frame(&bytes) {
                    Ok(prefix) if !prefix.is_empty() => return Some(prefix.into()),
                    Ok(_) => {}
                    Err(()) => return Some(self.error()),
                },
                Some(Err(_)) => return Some(self.error()),
                None if !self.saw_event => {
                    self.done = true;
                    self.cleanup.disarm();
                    return None;
                }
                None if self.terminal => {
                    let result = self
                        .review
                        .results(
                            std::mem::take(&mut self.tools).into_values(),
                            &self.client,
                            &self.ctx,
                            self.deadline.unwrap_or_else(Instant::now),
                        )
                        .await;
                    let (Ok(results), Some(mut delta)) = (result, self.delta.take()) else {
                        return Some(self.error());
                    };
                    delta["delta"]["safeguard_results"] = results;
                    self.held
                        .extend(encode_sse_event(Some("message_delta"), &delta.to_string()));
                    self.held.extend(encode_sse_event(
                        Some("message_stop"),
                        r#"{"type":"message_stop"}"#,
                    ));
                    self.done = true;
                    return Some(std::mem::take(&mut self.held).into());
                }
                None => return Some(self.error()),
            }
        }
    }

    fn frame(&mut self, bytes: &[u8]) -> Result<Vec<u8>, ()> {
        let mut prefix = Vec::new();
        for event in parse_sse_events(bytes) {
            self.saw_event = true;
            let data: Value = serde_json::from_str(&event.data).map_err(|_| ())?;
            let kind = data["type"].as_str().ok_or(())?;
            if self.terminal || (self.delta.is_some() && kind != "message_stop" && kind != "ping") {
                return Err(());
            }
            match kind {
                "error" => {
                    self.held.clear();
                    self.done = true;
                    prefix.extend(encode_sse_event(event.event.as_deref(), &event.data));
                    break;
                }
                "message_delta" => {
                    self.delta = Some(data);
                    continue;
                }
                "message_stop" => {
                    self.terminal = true;
                    continue;
                }
                "content_block_start" if data["content_block"]["type"] == "tool_use" => {
                    self.deadline
                        .get_or_insert_with(|| Instant::now() + RESPONSE_TIMEOUT);
                    if self.tools.len() >= MAX_TOOLS {
                        return Err(());
                    }
                    let index = data["index"].as_u64().ok_or(())?;
                    if self
                        .tools
                        .insert(index, Tool::from_block(&data["content_block"], false)?)
                        .is_some()
                    {
                        return Err(());
                    }
                }
                "content_block_delta" if data["delta"]["type"] == "input_json_delta" => {
                    let index = data["index"].as_u64().ok_or(())?;
                    let tool = self.tools.get_mut(&index).ok_or(())?;
                    let part = data["delta"]["partial_json"].as_str().ok_or(())?;
                    if tool.complete
                        || part.len() > MAX_ARGUMENT_BYTES.saturating_sub(tool.args.len())
                    {
                        return Err(());
                    }
                    tool.args.push_str(part);
                }
                "content_block_stop" => {
                    if let Some(tool) = data["index"]
                        .as_u64()
                        .and_then(|index| self.tools.get_mut(&index))
                    {
                        if tool.complete {
                            return Err(());
                        }
                        if tool.args.is_empty() {
                            tool.args.push_str("{}");
                        }
                        tool.complete = true;
                    }
                }
                _ => {}
            }
            let encoded = encode_sse_event(event.event.as_deref(), &event.data);
            if self.tools.is_empty() || kind == "ping" {
                prefix.extend(encoded);
            } else {
                if encoded.len() > MAX_PENDING_BYTES.saturating_sub(self.held.len()) {
                    return Err(());
                }
                self.held.extend(encoded);
            }
        }
        Ok(prefix)
    }

    fn error(&mut self) -> Bytes {
        self.terminal = false;
        self.done = true;
        self.held.clear();
        self.cleanup.abort();
        self.body = Body::empty().into_data_stream();
        if let Some(monitor) = self.ctx.monitor.as_ref() {
            monitor.stream_failed(&self.ctx.req_id, "Could not finish reviewing tool calls");
        }
        encode_sse_event(Some("error"), r#"{"type":"error","error":{"type":"api_error","message":"Could not finish reviewing tool calls"}}"#).into()
    }
}
