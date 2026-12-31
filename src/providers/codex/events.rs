use std::collections::BTreeMap;

use serde_json::Value;

const MAX_STAGED_EVENTS: usize = 1024;
const MAX_STAGED_BYTES: usize = 8 * 1024 * 1024;

/// Retry-safe structural staging is outside the 64-item delivery channels.
/// Bound both tiny-event count and payload bytes (one existing HTTP frame's
/// 8 MiB allowance). Preserve order and fail rather than discard required starts.
#[derive(Default)]
pub(crate) struct PendingStructuralEvents {
    events: Vec<Value>,
    bytes: usize,
    attempt_quota: Option<(Value, usize)>,
    early_reasoning: bool,
    stage_attempt_metadata: bool,
}

impl PendingStructuralEvents {
    pub(crate) fn with_early_reasoning(mut self) -> Self {
        self.early_reasoning = true;
        self
    }

    pub(crate) fn defer_attempt_metadata(mut self) -> Self {
        self.stage_attempt_metadata = true;
        self
    }

    pub fn push(&mut self, event: Value) -> Result<(), ()> {
        if self.events.len() + usize::from(self.attempt_quota.is_some()) >= MAX_STAGED_EVENTS {
            return Err(());
        }
        let quota_bytes = self.attempt_quota.as_ref().map_or(0, |(_, bytes)| *bytes);
        let remaining = MAX_STAGED_BYTES - self.bytes - quota_bytes;
        let bytes = super::translate::request::bounded_json_size(&event, remaining)
            .ok()
            .flatten()
            .ok_or(())?;
        self.bytes += bytes;
        self.events.push(event);
        Ok(())
    }

    /// Hold one normalized HTTP Messages quota in the same budget as the prefix.
    /// A replacement gets the old quota's space back; neither needs a raw copy.
    pub(super) fn replace_attempt_quota(&mut self, quota: Value) -> Result<(), ()> {
        if self.events.len() >= MAX_STAGED_EVENTS {
            return Err(());
        }
        let bytes =
            super::translate::request::bounded_json_size(&quota, MAX_STAGED_BYTES - self.bytes)
                .ok()
                .flatten()
                .ok_or(())?;
        self.attempt_quota = Some((quota, bytes));
        Ok(())
    }

    /// Preserve the complete upstream prefix until output commits. Classification
    /// decides retry eligibility, never permission for later controls to overtake it.
    pub fn stage(&mut self, event: Value, committed: &mut bool) -> Result<Vec<Value>, ()> {
        let kind = classify_stream_event(&event);
        // Visible thinking commits Messages output and ends retry eligibility;
        // raw consumers retain the deferred commit boundary.
        let commits = event_commits_output(&event)
            || (self.early_reasoning
                && event["type"] == "response.output_item.added"
                && event.pointer("/item/type").and_then(Value::as_str) == Some("reasoning"));
        if kind == CodexStreamEventKind::TerminalFailure && !*committed {
            self.clear();
            return Ok(vec![event]);
        }
        if *committed || commits || kind == CodexStreamEventKind::TerminalSuccess {
            *committed |= commits;
            let mut ready: Vec<_> = self.drain().collect();
            ready.push(event);
            return Ok(ready);
        }
        // A control can pass immediately only while there is no staged prefix.
        // WebSocket retries discard this attempt's identity and quota with it;
        // letting either escape could pair them with the replacement socket.
        let tentative_metadata = self.stage_attempt_metadata
            && (event["type"] == "codex.rate_limits"
                || event.pointer("/response/id").is_some_and(Value::is_string));
        if kind == CodexStreamEventKind::Control && self.events.is_empty() && !tentative_metadata {
            return Ok(vec![event]);
        }
        self.push(event)?;
        Ok(Vec::new())
    }

    pub(super) fn just_staged_opening_control(&self) -> bool {
        matches!(self.events.as_slice(), [event] if classify_stream_event(event) == CodexStreamEventKind::Control)
    }

    pub fn clear(&mut self) {
        self.events.clear();
        self.bytes = 0;
        self.attempt_quota = None;
    }

    pub fn drain(&mut self) -> impl Iterator<Item = Value> + '_ {
        self.bytes = 0;
        self.attempt_quota
            .take()
            .into_iter()
            .map(|(quota, _)| quota)
            .chain(self.events.drain(..))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CodexFailureKind {
    RateLimit,
    Overloaded,
    Transient,
    Permanent,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CodexStreamEventKind {
    Control,
    Structural,
    Semantic,
    TerminalSuccess,
    TerminalFailure,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CodexEventFailure {
    pub kind: CodexFailureKind,
    pub explicit_status: Option<u16>,
    pub status: u16,
    pub message: String,
    pub retry_after: Option<String>,
    pub code: Option<String>,
    pub error_type: Option<String>,
    pub param: Option<String>,
    pub response_id: Option<String>,
    pub request_id: Option<String>,
}

impl CodexEventFailure {
    pub fn retryable(&self) -> bool {
        matches!(
            self.kind,
            CodexFailureKind::RateLimit
                | CodexFailureKind::Overloaded
                | CodexFailureKind::Transient
        ) || (self.kind == CodexFailureKind::Unknown
            && self
                .explicit_status
                .is_some_and(|status| matches!(status, 500 | 502 | 503 | 504)))
    }

    pub fn client_status(&self) -> u16 {
        self.status
    }

    /// Metadata only: error traces must not include upstream payloads or messages.
    pub(crate) fn diagnostics(
        &self,
        source: &str,
        phase: &str,
        local_request_id: Option<&str>,
        last_event_type: Option<&str>,
        semantic_committed: bool,
    ) -> Value {
        serde_json::json!({
            "source":source, "phase":phase, "upstream_code":self.code, "upstream_type":self.error_type, "upstream_param":self.param,
            "upstream_status":self.explicit_status, "client_status":self.status,
            "classification":format!("{:?}", self.kind), "request_id":self.request_id,
            "local_request_id":local_request_id, "response_id":self.response_id,
            "last_event_type":last_event_type, "semantic_committed":semantic_committed
        })
    }

    pub fn client_error_type(&self) -> &'static str {
        client_error_type(self.client_status())
    }
}

/// One status mapping for HTTP errors, event errors and downstream SSE errors.
pub(crate) fn client_error_type(status: u16) -> &'static str {
    match status {
        400 | 422 => "invalid_request_error",
        401 => "authentication_error",
        403 => "permission_error",
        413 => "request_too_large",
        429 => "rate_limit_error",
        529 => "overloaded_error",
        _ => "api_error",
    }
}

/// Bound untrusted error text and remove control characters before exposing it.
pub(crate) fn sanitize_error_message(message: &str) -> String {
    message
        .chars()
        .filter(|ch| !ch.is_control() || *ch == '\n' || *ch == '\t')
        .take(2048)
        .collect()
}

pub(crate) fn classify_stream_event(payload: &Value) -> CodexStreamEventKind {
    if classify_event_failure(payload).is_some() {
        return CodexStreamEventKind::TerminalFailure;
    }
    match payload.get("type").and_then(Value::as_str) {
        Some("response.completed" | "response.done") => CodexStreamEventKind::TerminalSuccess,
        Some(
            "keepalive"
            | "response.created"
            | "response.in_progress"
            | "codex.rate_limits"
            | "response.web_search_call.in_progress"
            | "response.web_search_call.searching"
            | "response.web_search_call.completed",
        ) => CodexStreamEventKind::Control,
        Some(
            "response.reasoning_summary_text.delta"
            | "response.output_text.delta"
            | "response.refusal.delta"
            | "response.function_call_arguments.delta",
        ) if payload
            .get("delta")
            .and_then(Value::as_str)
            .is_some_and(|delta| !delta.is_empty()) =>
        {
            CodexStreamEventKind::Semantic
        }
        Some("response.output_item.done")
            if matches!(
                payload.pointer("/item/type").and_then(Value::as_str),
                Some("function_call" | "web_search_call")
            ) =>
        {
            CodexStreamEventKind::Semantic
        }
        _ => CodexStreamEventKind::Structural,
    }
}

/// Conservative transport boundary shared with ordered staging. A function start
/// exposes an executable call even when its arguments have not arrived yet.
pub(crate) fn event_commits_output(event: &Value) -> bool {
    classify_stream_event(event) == CodexStreamEventKind::Semantic
        || (event["type"] == "response.output_item.added"
            && event.pointer("/item/type").and_then(Value::as_str) == Some("function_call"))
}

/// Detect accepted output in buffered HTTP and WebSocket attempts. Track only
/// bounded identities and text-part closure; do not retain reducer content or
/// use this guard to decide when live output is published.
#[derive(Default)]
pub(super) struct BufferedOutputGuard {
    items: BTreeMap<usize, Option<BufferedItemIdentity>>, // None is a closed index.
    text_parts: BTreeMap<(usize, usize), bool>,           // Closed parts cannot gain new text.
    closed_before: usize,
}

struct BufferedItemIdentity {
    id: Option<String>,
    kind: &'static str,
}

impl BufferedOutputGuard {
    const MAX_TRACKED_ENTRIES: usize = 1024;
    const MAX_IDENTITY_BYTES: usize = 4 * 1024;

    fn index_for_id(&self, id: &str) -> Option<usize> {
        self.items.iter().find_map(|(&index, entry)| {
            (entry.as_ref().and_then(|item| item.id.as_deref()) == Some(id)).then_some(index)
        })
    }

    fn close(&mut self, index: usize) {
        self.text_parts.retain(|(output, _), _| *output != index);
        if self.items.contains_key(&index)
            || self.items.len() < Self::MAX_TRACKED_ENTRIES
            || index == self.closed_before
        {
            self.items.insert(index, None);
            while matches!(self.items.get(&self.closed_before), Some(None)) {
                self.items.remove(&self.closed_before);
                self.closed_before += 1;
            }
        }
    }

    pub(super) fn commits_output(&mut self, event: &Value) -> bool {
        if event_commits_output(event) {
            return true;
        }
        let Some(
            kind @ ("response.output_item.added"
            | "response.output_item.done"
            | "response.content_part.added"
            | "response.content_part.done"
            | "response.output_text.done"
            | "response.refusal.done"
            | "response.reasoning_summary_text.done"
            | "response.reasoning_summary_part.done"),
        ) = event["type"].as_str()
        else {
            return false;
        };
        let explicit = event["output_index"].as_u64().map(|index| index as usize);
        let id = event
            .get("item_id")
            .or_else(|| event.pointer("/item/id"))
            .and_then(Value::as_str);
        let known = id.and_then(|id| self.index_for_id(id));
        let Some(index) = explicit.or(known) else {
            return false;
        };
        let entry = self.items.get(&index);
        let open = entry.and_then(Option::as_ref);
        if index < self.closed_before
            || matches!(entry, Some(None))
            || known.is_some_and(|known| known != index)
            || id
                .zip(open.and_then(|item| item.id.as_deref()))
                .is_some_and(|(id, registered)| id != registered)
        {
            return false;
        }

        let item = &event["item"];
        let item_kind = item["type"].as_str();
        let item_id = item["id"].as_str();
        if kind == "response.output_item.added" {
            if entry.is_some()
                || self.items.len() >= Self::MAX_TRACKED_ENTRIES
                || event.get("item").is_none()
                || ["id", "call_id", "name", "type"].iter().any(|key| {
                    item[key]
                        .as_str()
                        .is_some_and(|text| text.len() > Self::MAX_IDENTITY_BYTES)
                })
                || item_id.is_some_and(|id| self.index_for_id(id).is_some())
            {
                return false;
            }
            let item_kind = match item_kind {
                Some("message") => "message",
                Some("reasoning") => "reasoning",
                Some("web_search_call") => "web_search_call",
                _ => {
                    self.close(index);
                    return false;
                }
            };
            self.items.insert(
                index,
                Some(BufferedItemIdentity {
                    id: item_id.map(str::to_owned),
                    kind: item_kind,
                }),
            );
            return false;
        }

        let nonempty = |value: &Value| value.as_str().is_some_and(|text| !text.is_empty());
        let part_has_text = |part: &Value| match part["type"].as_str() {
            Some("output_text") => nonempty(&part["text"]),
            Some("refusal") => nonempty(&part["refusal"]),
            _ => false,
        };
        let content_index = event["content_index"].as_u64().unwrap_or_default() as usize;
        let part_key = (index, content_index);
        let part_closed = self.text_parts.get(&part_key) == Some(&true);
        match kind {
            "response.content_part.added" => {
                if matches!(
                    event["part"]["type"].as_str(),
                    Some("output_text" | "refusal")
                ) && self.text_parts.len() < Self::MAX_TRACKED_ENTRIES
                {
                    self.text_parts.entry(part_key).or_insert(false);
                }
                !part_closed && part_has_text(&event["part"])
            }
            "response.content_part.done" => {
                if matches!(
                    event["part"]["type"].as_str(),
                    Some("output_text" | "refusal")
                ) && let Some(closed) = self.text_parts.get_mut(&part_key)
                {
                    *closed = true;
                }
                !part_closed && part_has_text(&event["part"])
            }
            "response.output_text.done" => !part_closed && nonempty(&event["text"]),
            "response.refusal.done" => !part_closed && nonempty(&event["refusal"]),
            "response.reasoning_summary_text.done" | "response.reasoning_summary_part.done" => {
                event
                    .get("text")
                    .or_else(|| event.pointer("/part/text"))
                    .is_some_and(nonempty)
            }
            "response.output_item.done" => {
                if event.get("item").is_none()
                    || open.is_some_and(|open| {
                        item_kind.is_some_and(|kind| kind != open.kind)
                            || item_id
                                .zip(open.id.as_deref())
                                .is_some_and(|(id, registered)| id != registered)
                    })
                {
                    return false;
                }
                let commits = match item_kind {
                    Some("message") => item["content"].as_array().is_some_and(|parts| {
                        parts.iter().enumerate().any(|(content_index, part)| {
                            self.text_parts.get(&(index, content_index)) != Some(&true)
                                && part_has_text(part)
                        })
                    }),
                    Some("reasoning") => {
                        item["summary"]
                            .as_array()
                            .is_some_and(|parts| parts.iter().any(|part| nonempty(&part["text"])))
                            || item_id
                                .filter(|id| !id.is_empty())
                                .or_else(|| open.and_then(|open| open.id.as_deref()))
                                .zip(item["encrypted_content"].as_str())
                                .is_some_and(|(id, content)| {
                                    super::translate::reasoning_signature::encodable_replay_parts(
                                        id, content,
                                    )
                                })
                    }
                    _ => false,
                };
                self.close(index);
                commits
            }
            _ => false,
        }
    }
}

pub(crate) fn event_is_terminal(payload: &Value) -> bool {
    matches!(
        classify_stream_event(payload),
        CodexStreamEventKind::TerminalSuccess | CodexStreamEventKind::TerminalFailure
    )
}

pub(crate) fn event_is_success_terminal(payload: &Value) -> bool {
    classify_stream_event(payload) == CodexStreamEventKind::TerminalSuccess
}

/// Upstream outcome for diagnostics only. A completed upstream response still
/// needs translation and body delivery; this is not the final request outcome.
pub(crate) fn terminal_outcome(payload: &Value) -> Option<&'static str> {
    match classify_stream_event(payload) {
        CodexStreamEventKind::TerminalSuccess => Some("completed"),
        CodexStreamEventKind::TerminalFailure => Some(
            if response_is_incomplete_terminal(payload)
                && usage_limit_event_error(payload).is_none()
            {
                "incomplete"
            } else if payload.pointer("/response/status").and_then(Value::as_str)
                == Some("cancelled")
            {
                "cancelled"
            } else {
                "failed"
            },
        ),
        _ => None,
    }
}

/// SSE errors carry fields at the top level; WebSocket errors may nest them.
pub(crate) fn event_error(payload: &Value) -> Option<&Value> {
    payload
        .get("error")
        .filter(|error| !error.is_null())
        .or_else(|| {
            payload
                .pointer("/response/error")
                .filter(|error| !error.is_null())
        })
        .or_else(|| {
            (payload.get("type").and_then(Value::as_str) == Some("error")).then_some(payload)
        })
}

pub(crate) fn response_is_incomplete_terminal(payload: &Value) -> bool {
    let event_type = payload.get("type").and_then(Value::as_str);
    let incomplete_details = payload.pointer("/response/incomplete_details");
    matches!(
        event_type,
        Some("response.completed" | "response.incomplete" | "response.done")
    ) && (event_type == Some("response.incomplete")
        || payload.pointer("/response/status").and_then(Value::as_str) == Some("incomplete")
        || incomplete_details.is_some_and(|details| !details.is_null()))
}

fn recognized_failure_kind(reason: &str) -> Option<CodexFailureKind> {
    match reason {
        "context_length_exceeded"
        | "insufficient_quota"
        | "usage_not_included"
        | "cyber_policy"
        | "invalid_prompt"
        | "bio_policy"
        | "invalid_api_key"
        | "authentication_error"
        | "permission_denied"
        | "permission_error"
        | "invalid_request_error" => Some(CodexFailureKind::Permanent),
        "rate_limit_exceeded" | "rate_limit_error" => Some(CodexFailureKind::RateLimit),
        "server_is_overloaded" | "slow_down" | "overloaded_error" => {
            Some(CodexFailureKind::Overloaded)
        }
        "server_error" | "internal_server_error" | "internal_error" => {
            Some(CodexFailureKind::Transient)
        }
        _ => None,
    }
}

pub(crate) fn classify_event_failure(payload: &Value) -> Option<CodexEventFailure> {
    let event_type = payload.get("type").and_then(Value::as_str).unwrap_or("");
    // These failures describe an unsupported hosted tool, not the response.
    if matches!(
        event_type,
        "response.mcp_call.failed" | "response.mcp_list_tools.failed"
    ) {
        return None;
    }
    let response_status = payload.pointer("/response/status").and_then(Value::as_str);
    if event_type == "codex.rate_limits" {
        return None;
    }
    let quota_error = usage_limit_event_error(payload);
    let usage_limit = quota_error.is_some();
    if !usage_limit && response_is_incomplete_terminal(payload) {
        let reason = payload
            .pointer("/response/incomplete_details/reason")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        return Some(CodexEventFailure {
            kind: CodexFailureKind::Transient,
            explicit_status: None,
            status: 503,
            message: sanitize_error_message(&format!(
                "Incomplete response returned, reason: {reason}"
            )),
            retry_after: None,
            code: None,
            error_type: None,
            param: None,
            response_id: scalar_string(payload.pointer("/response/id")),
            request_id: scalar_string(payload.get("request_id")),
        });
    }
    let error = quota_error.or_else(|| event_error(payload));
    if !(matches!(event_type, "response.failed" | "response.error" | "error")
        || matches!(event_type, "response.completed" | "response.done")
            && response_status.is_some_and(|status| status != "completed"))
        && response_status != Some("failed")
        && error.is_none()
    {
        return None;
    }

    let explicit_status = numeric_status(payload)
        .or_else(|| {
            error
                .and_then(|value| value.get("status"))
                .and_then(Value::as_u64)
        })
        .and_then(|status| u16::try_from(status).ok());
    let code = error
        .and_then(|value| value.get("code"))
        .and_then(Value::as_str);
    // A flat payload's type is the event discriminator, not an error family.
    let error_type = error
        .filter(|error| !std::ptr::eq(*error, payload))
        .and_then(|value| value.get("type"))
        .and_then(Value::as_str);
    // Permanent evidence prevents replay even alongside a generic transient
    // family or numeric 5xx. Preserve the original fields for diagnostics.
    let classification_code = code
        .filter(|reason| recognized_failure_kind(reason) == Some(CodexFailureKind::Permanent))
        .or_else(|| {
            error_type.filter(|reason| {
                recognized_failure_kind(reason) == Some(CodexFailureKind::Permanent)
            })
        })
        .or_else(|| code.filter(|reason| recognized_failure_kind(reason).is_some()))
        .or_else(|| error_type.filter(|reason| recognized_failure_kind(reason).is_some()))
        .or(code)
        .or(error_type);
    let recognized_kind = classification_code.and_then(recognized_failure_kind);
    let raw_message = [
        error.and_then(|value| value.get("detail")),
        payload.get("detail"),
        error.and_then(|value| value.get("message")),
        payload.get("message"),
    ]
    .into_iter()
    .flatten()
    .filter_map(Value::as_str)
    .find(|message| !message.trim().is_empty());
    let message = match (quota_error, classification_code, raw_message) {
        (Some(error), _, _) => usage_limit_message(error),
        (_, _, Some(message)) => sanitize_error_message(message),
        (_, Some("cyber_policy"), None) => {
            "This request has been flagged for possible cybersecurity risk.".to_string()
        }
        (_, Some("invalid_prompt" | "bio_policy"), None) => "Invalid request.".to_string(),
        _ => "Upstream error".to_string(),
    };
    let lower = message.to_ascii_lowercase();
    let untyped = code.is_none() && explicit_status.is_none() && error_type.is_none();
    let context_window = classification_code == Some("context_length_exceeded")
        || (untyped
            && (lower.contains("context window") || lower.contains("context length exceeded")));

    let kind =
        if usage_limit || context_window || recognized_kind == Some(CodexFailureKind::Permanent) {
            CodexFailureKind::Permanent
        } else if matches!(
            classification_code,
            Some("server_is_overloaded" | "slow_down")
        ) {
            CodexFailureKind::Overloaded
        } else if classification_code.is_some()
            && recognized_kind.is_none()
            && (explicit_status.is_none()
                || explicit_status.is_some_and(|status| matches!(status, 500 | 502 | 503 | 504)))
        {
            // An unfamiliar cause stays unknown. A real numeric 5xx remains a
            // separate retry signal; a projected/default 500 does not supply one.
            CodexFailureKind::Unknown
        } else if explicit_status == Some(429)
            || recognized_kind == Some(CodexFailureKind::RateLimit)
            || (untyped && lower.contains("rate limit"))
        {
            CodexFailureKind::RateLimit
        } else if explicit_status == Some(529)
            || recognized_kind == Some(CodexFailureKind::Overloaded)
            || error_type.and_then(recognized_failure_kind) == Some(CodexFailureKind::Overloaded)
            || (untyped && lower.contains("overloaded"))
        {
            CodexFailureKind::Overloaded
        } else if (untyped
            && error.is_none()
            && matches!(event_type, "response.completed" | "response.done")
            && matches!(
                response_status,
                Some("cancelled" | "in_progress" | "queued")
            ))
            || explicit_status.is_some_and(|status| matches!(status, 500 | 502 | 503 | 504))
            || recognized_kind == Some(CodexFailureKind::Transient)
            || error_type.and_then(recognized_failure_kind) == Some(CodexFailureKind::Transient)
            || (untyped && retryable_message(&lower))
        {
            CodexFailureKind::Transient
        } else if explicit_status.is_some_and(|status| (400..500).contains(&status)) {
            CodexFailureKind::Permanent
        } else {
            CodexFailureKind::Unknown
        };
    let status = if usage_limit {
        429
    } else if context_window {
        413
    } else {
        explicit_status.unwrap_or(match classification_code {
            Some("cyber_policy" | "invalid_prompt" | "bio_policy") => 400,
            Some("insufficient_quota") => 429,
            Some("usage_not_included" | "permission_denied" | "permission_error") => 403,
            Some("invalid_api_key" | "authentication_error") => 401,
            Some("invalid_request_error") => 400,
            _ => match kind {
                CodexFailureKind::RateLimit => 429,
                CodexFailureKind::Overloaded => 529,
                CodexFailureKind::Transient => 503,
                CodexFailureKind::Permanent | CodexFailureKind::Unknown => 500,
            },
        })
    };
    let retry_after = if usage_limit {
        None
    } else {
        error
            .and_then(|value| value.get("retry_after"))
            .and_then(scalar_string_value)
            .or_else(|| {
                error
                    .and_then(|value| value.get("retry_after_seconds"))
                    .and_then(scalar_string_value)
            })
            .or_else(|| scalar_string(payload.get("retry_after_seconds")))
            .or_else(|| scalar_string(payload.pointer("/headers/retry-after")))
            .or_else(|| scalar_string(payload.pointer("/headers/Retry-After")))
    };

    Some(CodexEventFailure {
        kind,
        explicit_status,
        status,
        message,
        retry_after,
        code: code.map(str::to_string),
        error_type: error_type.map(str::to_string),
        param: error
            .and_then(|value| value.get("param"))
            .and_then(Value::as_str)
            .map(str::to_string),
        response_id: scalar_string(payload.pointer("/response/id")),
        request_id: scalar_string(payload.get("request_id"))
            .or_else(|| scalar_string(payload.pointer("/headers/x-request-id"))),
    })
}

/// Which known upstream quota window ran out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexLimitWindow {
    FiveHour,
    SevenDay,
}

impl CodexLimitWindow {
    pub(super) fn from_minutes(minutes: &Value) -> Option<Self> {
        match numeric_value(Some(minutes))? {
            300 => Some(Self::FiveHour),
            10_080 => Some(Self::SevenDay),
            _ => None,
        }
    }

    pub(crate) fn claim(self) -> &'static str {
        match self {
            CodexLimitWindow::FiveHour => "five_hour",
            CodexLimitWindow::SevenDay => "seven_day",
        }
    }
}

/// Quota exhaustion reported by Codex, together with the reset clock upstream
/// sends alongside it. Unlike a transient rate limit this does not clear on a
/// backoff, so the reset time is the only useful thing to report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexUsageLimit {
    pub message: String,
    pub resets_at: Option<u64>,
    pub window: Option<CodexLimitWindow>,
}

/// Build evidence for a later premature WebSocket close. A snapshot is not a
/// terminal event: successful responses may still spend credits after it.
pub(super) fn quota_close_snapshot(payload: &Value, now: u64) -> Option<CodexUsageLimit> {
    if payload.get("type")?.as_str()? != "codex.rate_limits" {
        return None;
    }
    let limits = payload.get("rate_limits")?;
    let credits = payload.get("credits")?;
    if limits.get("allowed")?.as_bool()?
        || !limits.get("limit_reached")?.as_bool()?
        || credits.get("has_credits")?.as_bool()?
        || credits.get("unlimited")?.as_bool()?
    {
        return None;
    }
    let zero_balance = match credits.get("balance") {
        None | Some(Value::Null) => true,
        Some(Value::String(balance)) => balance.parse::<f64>() == Ok(0.0),
        Some(balance) => balance.as_f64() == Some(0.0),
    };
    if !zero_balance {
        return None;
    }

    let mut exhausted = ["primary", "secondary"]
        .into_iter()
        .filter_map(|name| limits.get(name))
        .filter(|window| {
            window
                .get("used_percent")
                .and_then(Value::as_f64)
                .is_some_and(|used| used >= 100.0)
        });
    let window = exhausted.next()?;
    if exhausted.next().is_some() {
        return None;
    }
    let kind = CodexLimitWindow::from_minutes(window.get("window_minutes")?)?;
    let resets_at = match window.get("reset_at") {
        Some(value) => numeric_value(Some(value))?,
        None => now.checked_add(numeric_value(window.get("reset_after_seconds"))?)?,
    };
    (resets_at > now).then(|| CodexUsageLimit {
        message: "The usage limit has been reached".to_owned(),
        resets_at: Some(resets_at),
        window: Some(kind),
    })
}

/// Recognise the `usage_limit_reached` error Codex emits when a subscription
/// window is spent. Upstream puts the clock both in the error body
/// (`resets_at`, `resets_in_seconds`) and in `X-Codex-*` headers mirrored into
/// the event payload.
pub(crate) fn usage_limit_from_event(payload: &Value) -> Option<CodexUsageLimit> {
    usage_limit_from_event_with_headers(payload, &[])
}

/// Read a quota exhaustion event while consulting the current HTTP response
/// headers for metadata that is absent from the event payload.
pub(crate) fn usage_limit_from_event_with_headers(
    payload: &Value,
    headers: &[(String, String)],
) -> Option<CodexUsageLimit> {
    let error = usage_limit_event_error(payload)?;
    Some(usage_limit_details(payload, error, headers))
}

/// Read a JSON error envelope or a typed SSE failure, not arbitrary event
/// content. Both paths use the same explicit quota evidence as live ingress.
pub(crate) fn usage_limit_from_response(
    body: &[u8],
    headers: &[(String, String)],
) -> Option<CodexUsageLimit> {
    if let Ok(payload) = serde_json::from_slice::<Value>(body) {
        return usage_limit_from_event_with_headers(&payload, headers);
    }
    crate::anthropic::sse::parse_sse_events(body)
        .into_iter()
        .filter_map(|event| serde_json::from_str::<Value>(&event.data).ok())
        .find_map(|payload| usage_limit_from_event_with_headers(&payload, headers))
}

fn explicit_usage_limit_error(error: &Value) -> Option<&Value> {
    ["type", "code"]
        .into_iter()
        .any(|field| error.get(field).and_then(Value::as_str) == Some("usage_limit_reached"))
        .then_some(error)
}

fn usage_limit_event_error(payload: &Value) -> Option<&Value> {
    // Some upstream error envelopes omit the event discriminator, including
    // when framed as SSE. Only accept the explicit top-level error object.
    if payload.get("type").is_none()
        && payload
            .get("status")
            .and_then(Value::as_str)
            .is_none_or(|status| status == "failed")
    {
        return explicit_usage_limit_error(payload.get("error")?);
    }
    match payload.get("type").and_then(Value::as_str) {
        Some("response.failed" | "response.error" | "error") => {}
        Some("response.incomplete") => {
            return explicit_usage_limit_error(payload.pointer("/response/error")?);
        }
        Some("response.done" | "response.completed")
            if payload.pointer("/response/status").and_then(Value::as_str) == Some("failed") => {}
        _ => return None,
    }
    explicit_usage_limit_error(event_error(payload)?)
}

fn usage_limit_details(
    payload: &Value,
    error: &Value,
    response_headers: &[(String, String)],
) -> CodexUsageLimit {
    let resets_at = numeric_value(error.get("resets_at"));
    let resets_in_seconds = numeric_value(error.get("resets_in_seconds"));
    let limiting_prefix =
        limiting_window_prefix(payload, response_headers, resets_in_seconds, resets_at);
    let resets_at = resets_at.or_else(|| {
        let prefix = limiting_prefix?;
        header_number(
            payload,
            response_headers,
            &format!("X-Codex-{prefix}-Reset-At"),
        )
    });
    let window = limiting_prefix.and_then(|prefix| {
        match header_number(
            payload,
            response_headers,
            &format!("X-Codex-{prefix}-Window-Minutes"),
        ) {
            Some(300) => Some(CodexLimitWindow::FiveHour),
            Some(10_080) => Some(CodexLimitWindow::SevenDay),
            _ => None,
        }
    });

    CodexUsageLimit {
        message: usage_limit_message(error),
        resets_at,
        window,
    }
}

fn usage_limit_message(error: &Value) -> String {
    sanitize_error_message(
        error
            .get("message")
            .and_then(Value::as_str)
            .filter(|text| !text.trim().is_empty())
            .unwrap_or("Usage limit reached"),
    )
}

/// Codex sends the clock for both windows on every limit error, so the one that
/// actually ran out is the one whose countdown or reset epoch matches the
/// error's own clock.
fn limiting_window_prefix(
    payload: &Value,
    response_headers: &[(String, String)],
    resets_in_seconds: Option<u64>,
    resets_at: Option<u64>,
) -> Option<&'static str> {
    let by_countdown = resets_in_seconds.and_then(|actual| {
        matching_window(
            actual,
            header_number(
                payload,
                response_headers,
                "X-Codex-Primary-Reset-After-Seconds",
            ),
            header_number(
                payload,
                response_headers,
                "X-Codex-Secondary-Reset-After-Seconds",
            ),
        )
    });
    let by_epoch = resets_at.and_then(|actual| {
        matching_window(
            actual,
            header_number(payload, response_headers, "X-Codex-Primary-Reset-At"),
            header_number(payload, response_headers, "X-Codex-Secondary-Reset-At"),
        )
    });
    match (by_countdown, by_epoch) {
        (Some(countdown), Some(epoch)) if countdown != epoch => None,
        _ => by_countdown.or(by_epoch),
    }
}

fn matching_window(
    actual: u64,
    primary: Option<u64>,
    secondary: Option<u64>,
) -> Option<&'static str> {
    // The error and window clocks may be sampled across a second boundary.
    // Require one matching clock, not merely the nearest reported window.
    let matches_clock =
        |reported: Option<u64>| reported.is_some_and(|clock| actual.abs_diff(clock) <= 1);
    match (matches_clock(primary), matches_clock(secondary)) {
        (true, false) => Some("Primary"),
        (false, true) => Some("Secondary"),
        _ => None,
    }
}

fn header_number(
    payload: &Value,
    response_headers: &[(String, String)],
    name: &str,
) -> Option<u64> {
    payload
        .get("headers")
        .and_then(Value::as_object)
        .and_then(|headers| {
            headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .and_then(|(_, value)| numeric_value(Some(value)))
        })
        .or_else(|| {
            response_headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .and_then(|(_, value)| value.parse().ok())
        })
}

fn numeric_value(value: Option<&Value>) -> Option<u64> {
    match value? {
        Value::Number(number) => number.as_u64(),
        Value::String(raw) => raw.parse().ok(),
        _ => None,
    }
}

pub(crate) fn first_event_failure(body: &[u8]) -> Option<CodexEventFailure> {
    for event in crate::anthropic::sse::parse_sse_events(body) {
        if event.data == "[DONE]" {
            continue;
        }
        let Ok(payload) = serde_json::from_str::<Value>(&event.data) else {
            continue;
        };
        if let Some(failure) = classify_event_failure(&payload) {
            return Some(failure);
        }
    }
    None
}

pub(crate) fn numeric_status(payload: &Value) -> Option<u64> {
    payload
        .get("status")
        .and_then(Value::as_u64)
        .or_else(|| payload.get("status_code").and_then(Value::as_u64))
}

fn scalar_string(value: Option<&Value>) -> Option<String> {
    value.and_then(scalar_string_value)
}

fn scalar_string_value(value: &Value) -> Option<String> {
    match value {
        Value::String(value) => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        _ => None,
    }
}

fn retryable_message(message: &str) -> bool {
    [
        "server error",
        "internal server error",
        "service unavailable",
        "bad gateway",
        "gateway timeout",
        "temporarily unavailable",
        "you can retry your request",
        "socket connection was closed unexpectedly",
        "connection closed unexpectedly",
        "operation timed out",
        "connection reset",
        "connection closed",
        "timed out",
        "timeout",
        "econnreset",
        "epipe",
        "etimedout",
        "und_err_socket",
        "fetch failed",
        "unexpected eof",
    ]
    .iter()
    .any(|needle| message.contains(needle))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn early_reasoning_commits_ordered_prefix_only_when_enabled() {
        let prefix = serde_json::json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"m"}});
        let reasoning = serde_json::json!({"type":"response.output_item.added","output_index":1,"item":{"type":"reasoning","id":"r"}});
        let mut deferred = PendingStructuralEvents::default();
        let mut early = PendingStructuralEvents::default().with_early_reasoning();
        let mut default_committed = false;
        let mut early_committed = false;
        for event in [&prefix, &reasoning] {
            assert!(
                deferred
                    .stage(event.clone(), &mut default_committed)
                    .unwrap()
                    .is_empty()
            );
        }
        assert!(!default_committed);
        assert!(
            early
                .stage(prefix.clone(), &mut early_committed)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            early
                .stage(reasoning.clone(), &mut early_committed)
                .unwrap(),
            vec![prefix, reasoning]
        );
        assert!(early_committed);
    }

    #[test]
    fn structural_staging_preserves_order_and_bounds_bytes_independently() {
        let mut pending = PendingStructuralEvents::default();
        for index in 0..3 {
            pending
                .push(serde_json::json!({"output_index":index}))
                .unwrap();
        }
        let indexes: Vec<_> = pending
            .drain()
            .map(|item| item["output_index"].as_u64().unwrap())
            .collect();
        assert_eq!(indexes, [0, 1, 2]);
        assert!(
            pending
                .push(serde_json::json!({"blob":"x".repeat(8 * 1024 * 1024)}))
                .is_err()
        );
        pending.clear();
        pending.push(serde_json::json!({"output_index":3})).unwrap();
        assert_eq!(pending.drain().count(), 1);
    }

    #[test]
    fn attempt_quota_shares_structural_staging_budget() {
        use serde_json::json;

        let mut pending = PendingStructuralEvents::default();
        let quota =
            json!({"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":23.0}}});
        let quota_bytes = quota.to_string().len();
        let overhead = json!({"text":""}).to_string().len();
        let prefix = |bytes| json!({"text":"x".repeat(bytes - overhead)});
        pending.replace_attempt_quota(quota.clone()).unwrap();
        assert!(
            pending
                .push(prefix(MAX_STAGED_BYTES - quota_bytes + 1))
                .is_err()
        );
        let fits = prefix(MAX_STAGED_BYTES - quota_bytes);
        pending.push(fits).unwrap();

        let larger = json!({"type":"codex.rate_limits","plan_type":"pro","rate_limits":{"primary":{"used_percent":23.0}}});
        assert!(pending.replace_attempt_quota(larger).is_err());
        let replacement =
            json!({"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":42.0}}});
        pending.replace_attempt_quota(replacement.clone()).unwrap();
        let mut ready = pending.drain();
        assert_eq!(ready.next(), Some(replacement));
        assert_eq!(ready.count(), 1);
        pending.push(prefix(MAX_STAGED_BYTES)).unwrap();
        assert!(pending.replace_attempt_quota(quota).is_err());
    }

    /// Shape recorded from a live turn that exhausted the five hour window: the
    /// clock arrives both in the error body and in the mirrored `X-Codex-*`
    /// headers, and the primary window is the one that ran out.
    fn spent_five_hour_window() -> Value {
        serde_json::json!({
            "type": "error",
            "status_code": 429,
            "error": {
                "type": "usage_limit_reached",
                "message": "The usage limit has been reached",
                "plan_type": "plus",
                "resets_at": 1788879437u64,
                "resets_in_seconds": 9568u64
            },
            "headers": {
                "X-Codex-Primary-Used-Percent": "100",
                "X-Codex-Primary-Window-Minutes": "300",
                "X-Codex-Primary-Reset-After-Seconds": "9569",
                "X-Codex-Primary-Reset-At": "1788879438",
                "X-Codex-Secondary-Used-Percent": "16",
                "X-Codex-Secondary-Window-Minutes": "10080",
                "X-Codex-Secondary-Reset-After-Seconds": "596369",
                "X-Codex-Secondary-Reset-At": "1789466238"
            }
        })
    }

    #[test]
    fn incomplete_reason_message_is_sanitized_and_bounded() {
        let reason = format!("{}\u{1b}{}", "A".repeat(100), "B".repeat(3000));
        let failure = classify_event_failure(&serde_json::json!({"type":"response.incomplete","response":{"incomplete_details":{"reason":reason}}})).unwrap();
        assert!(!failure.message.contains('\u{1b}'));
        assert!(failure.message.chars().count() <= 2048);
    }

    #[test]
    fn unfamiliar_code_preserves_recognized_overload_family() {
        assert_combined_error_evidence(
            "new_native_code",
            "overloaded_error",
            None,
            529,
            CodexFailureKind::Overloaded,
            true,
        );
    }

    #[test]
    fn unfamiliar_code_preserves_recognized_server_family() {
        assert_combined_error_evidence(
            "new_native_code",
            "server_error",
            None,
            503,
            CodexFailureKind::Transient,
            true,
        );
    }

    #[test]
    fn unfamiliar_code_preserves_permanent_family_over_real_500() {
        assert_combined_error_evidence(
            "new_native_code",
            "authentication_error",
            Some(500),
            500,
            CodexFailureKind::Permanent,
            false,
        );
    }

    #[test]
    fn specific_permanent_code_overrides_generic_transient_family() {
        assert_combined_error_evidence(
            "invalid_prompt",
            "server_error",
            None,
            400,
            CodexFailureKind::Permanent,
            false,
        );
    }

    fn assert_combined_error_evidence(
        code: &str,
        error_type: &str,
        status: Option<u16>,
        want_status: u16,
        want_kind: CodexFailureKind,
        retryable: bool,
    ) {
        let failure = classify_event_failure(&serde_json::json!({"type":"error","status":status,
            "error":{"code":code,"type":error_type,"message":"synthetic failure"}}))
        .unwrap();
        assert_eq!(failure.kind, want_kind);
        assert_eq!(failure.status, want_status);
        assert_eq!(failure.retryable(), retryable);
        let diagnostics = failure.diagnostics("websocket", "buffered", None, Some("error"), false);
        assert_eq!(diagnostics["upstream_code"], code);
        assert_eq!(diagnostics["upstream_type"], error_type);
    }

    #[test]
    fn recognized_nested_error_types_preserve_family_without_code() {
        for (error_type, status, kind) in [
            ("rate_limit_error", 429, CodexFailureKind::RateLimit),
            ("authentication_error", 401, CodexFailureKind::Permanent),
            ("permission_error", 403, CodexFailureKind::Permanent),
            ("invalid_request_error", 400, CodexFailureKind::Permanent),
            ("context_length_exceeded", 413, CodexFailureKind::Permanent),
            ("server_error", 503, CodexFailureKind::Transient),
            ("overloaded_error", 529, CodexFailureKind::Overloaded),
        ] {
            let failure = classify_event_failure(&serde_json::json!({"type":"error","error":{"type":error_type,"code":null,"message":"synthetic failure"}})).unwrap();
            assert_eq!(failure.status, status, "{error_type}");
            assert_eq!(failure.kind, kind, "{error_type}");
        }
    }

    #[test]
    fn flat_event_discriminator_does_not_mask_untyped_failure() {
        for payload in [
            serde_json::json!({"type":"error","message":"upstream overloaded"}),
            serde_json::json!({"type":"error","error":{"message":"upstream overloaded"}}),
        ] {
            let failure = classify_event_failure(&payload).unwrap();
            assert_eq!(failure.kind, CodexFailureKind::Overloaded);
            assert_eq!(failure.status, 529);
        }
    }

    #[test]
    fn typed_generic_400_context_message_remains_400() {
        let failure = classify_event_failure(&serde_json::json!({"type":"error","status":400,
            "error":{"type":"invalid_request_error","param":"input","message":"input exceeds context window"}})).unwrap();
        assert_eq!(failure.status, 400);
        assert_eq!(failure.client_error_type(), "invalid_request_error");
        assert!(!failure.retryable());
    }

    #[test]
    fn unknown_typed_failure_never_guesses_from_message() {
        let failure = classify_event_failure(&serde_json::json!({
            "type":"response.failed", "response":{"error":{"code":"new_unknown_code","message":"overloaded rate limit"}}
        })).unwrap();
        assert_eq!(failure.status, 500);
        assert!(!failure.retryable());
    }

    #[test]
    fn terminal_noncompleted_status_cannot_publish_success() {
        for status in ["failed", "cancelled", "in_progress", "unknown"] {
            for event_type in ["response.completed", "response.done"] {
                let payload = serde_json::json!({"type":event_type,"response":{"status":status}});
                assert!(
                    !event_is_success_terminal(&payload),
                    "{event_type}/{status}"
                );
            }
        }
    }

    #[test]
    fn flat_server_error_preserves_message_and_classification() {
        let failure = classify_event_failure(&serde_json::json!({
            "type":"error", "code":"server_error", "message":"synthetic upstream failure"
        }))
        .unwrap();
        assert_eq!(failure.message, "synthetic upstream failure");
        assert_eq!(failure.kind, CodexFailureKind::Transient);
        assert_eq!(failure.status, 503);
        assert!(failure.retryable());
    }

    #[test]
    fn nested_websocket_error_is_equivalent() {
        for (code, status, kind) in [
            ("server_error", 503, CodexFailureKind::Transient),
            ("slow_down", 529, CodexFailureKind::Overloaded),
            ("insufficient_quota", 429, CodexFailureKind::Permanent),
            ("invalid_api_key", 401, CodexFailureKind::Permanent),
            ("context_length_exceeded", 413, CodexFailureKind::Permanent),
            ("invalid_prompt", 400, CodexFailureKind::Permanent),
        ] {
            for payload in [
                serde_json::json!({"type":"error","code":code,"message":"synthetic failure"}),
                serde_json::json!({"type":"error","error":{"code":code,"message":"synthetic failure"}}),
            ] {
                let failure = classify_event_failure(&payload).unwrap();
                assert_eq!(failure.message, "synthetic failure", "{code}");
                assert_eq!(failure.status, status, "{code}");
                assert_eq!(failure.kind, kind, "{code}");
            }
        }
    }

    #[test]
    fn typed_permanent_error_is_not_reclassified_from_message() {
        let failure = classify_event_failure(&serde_json::json!({
            "type":"error", "status":400,
            "error":{"code":"invalid_prompt","message":"rate limit overloaded context window"}
        }))
        .unwrap();
        assert_eq!(failure.status, 400);
        assert!(!failure.retryable());
    }

    #[test]
    fn quota_close_snapshot_requires_unambiguous_exhaustion_and_no_credits() {
        let now = 100_000;
        let snapshot = serde_json::json!({"type":"codex.rate_limits","rate_limits":{
            "allowed":false,"limit_reached":true,"primary":{
                "used_percent":100,"window_minutes":300,"reset_after_seconds":90
            }},"credits":{"has_credits":false,"unlimited":false,"balance":"0"}});
        let limit = quota_close_snapshot(&snapshot, now).unwrap();
        assert_eq!(limit.window, Some(CodexLimitWindow::FiveHour));
        assert_eq!(limit.resets_at, Some(now + 90));
        assert!(classify_event_failure(&snapshot).is_none());
        for (replacement, value) in [
            ("/rate_limits/allowed", serde_json::json!(true)),
            ("/rate_limits/limit_reached", serde_json::Value::Null),
            ("/rate_limits/primary/used_percent", serde_json::json!(70)),
            (
                "/rate_limits/primary/reset_after_seconds",
                serde_json::json!(0),
            ),
            (
                "/rate_limits/primary/reset_after_seconds",
                serde_json::json!(u64::MAX),
            ),
            ("/credits", serde_json::Value::Null),
            ("/credits/has_credits", serde_json::json!(true)),
            ("/credits/unlimited", serde_json::json!(true)),
            ("/credits/balance", serde_json::json!(1.25)),
            ("/credits/balance", serde_json::json!("bad balance")),
        ] {
            let mut changed = snapshot.clone();
            *changed.pointer_mut(replacement).unwrap() = value;
            assert!(
                quota_close_snapshot(&changed, now).is_none(),
                "{replacement}: {changed}"
            );
        }
        let mut both = snapshot.clone();
        both["rate_limits"]["secondary"] = serde_json::json!({
            "used_percent":100,"window_minutes":10080,"reset_at":now+100
        });
        assert!(quota_close_snapshot(&both, now).is_none());
        let mut elapsed = snapshot.clone();
        elapsed["rate_limits"]["primary"]["reset_at"] = serde_json::json!(now - 1);
        assert!(quota_close_snapshot(&elapsed, now).is_none());
    }

    #[test]
    fn reads_usage_limit_reset_clock() {
        let limit = usage_limit_from_event(&spent_five_hour_window()).expect("usage limit");
        assert_eq!(limit.message, "The usage limit has been reached");
        assert_eq!(limit.resets_at, Some(1788879437));
        assert_eq!(limit.window, Some(CodexLimitWindow::FiveHour));
        assert_eq!(limit.window.unwrap().claim(), "five_hour");
    }

    #[test]
    fn attributes_the_window_whose_clock_matches() {
        let mut payload = spent_five_hour_window();
        // Both clocks now identify the weekly window rather than disagreeing.
        payload["error"]["resets_in_seconds"] = serde_json::json!(596_368u64);
        payload["error"]["resets_at"] = serde_json::json!(1789466238u64);
        let limit = usage_limit_from_event(&payload).expect("usage limit");
        assert_eq!(limit.window, Some(CodexLimitWindow::SevenDay));
        assert_eq!(limit.resets_at, Some(1789466238));
    }

    #[test]
    fn falls_back_to_header_clock_when_body_omits_it() {
        let mut payload = spent_five_hour_window();
        payload["error"]
            .as_object_mut()
            .unwrap()
            .remove("resets_at");
        let limit = usage_limit_from_event(&payload).expect("usage limit");
        assert_eq!(limit.resets_at, Some(1788879438));
    }

    #[test]
    fn attributes_window_by_body_epoch_when_countdown_is_missing() {
        let mut payload = spent_five_hour_window();
        payload["error"]
            .as_object_mut()
            .unwrap()
            .remove("resets_in_seconds");
        payload["error"]["resets_at"] = serde_json::json!(1789466238u64);
        let limit = usage_limit_from_event(&payload).expect("usage limit");
        assert_eq!(limit.resets_at, Some(1789466238));
        assert_eq!(limit.window, Some(CodexLimitWindow::SevenDay));
    }

    #[test]
    fn preserves_ambiguous_body_epoch_without_claim() {
        let mut payload = spent_five_hour_window();
        payload["error"]
            .as_object_mut()
            .unwrap()
            .remove("resets_in_seconds");
        payload["error"]["resets_at"] = serde_json::json!(150u64);
        payload["headers"]["X-Codex-Primary-Reset-At"] = serde_json::json!(100u64);
        payload["headers"]["X-Codex-Secondary-Reset-At"] = serde_json::json!(200u64);
        let limit = usage_limit_from_event(&payload).expect("usage limit");
        assert_eq!(limit.resets_at, Some(150));
        assert_eq!(limit.window, None);
    }

    #[test]
    fn omits_header_reset_and_claim_without_identifying_body_clock() {
        let mut payload = spent_five_hour_window();
        payload["error"]
            .as_object_mut()
            .unwrap()
            .remove("resets_at");
        payload["error"]
            .as_object_mut()
            .unwrap()
            .remove("resets_in_seconds");
        let limit = usage_limit_from_event(&payload).expect("usage limit");
        assert_eq!(limit.resets_at, None);
        assert_eq!(limit.window, None);
    }

    #[test]
    fn quota_without_a_matching_window_clock_has_no_claim() {
        let error = serde_json::json!({"type":"error", "error":{
            "code":"usage_limit_reached", "resets_at":500
        }, "headers":{
            "X-Codex-Primary-Window-Minutes":300,"X-Codex-Primary-Reset-At":200
        }});
        let mut both = error.clone();
        both["headers"]["X-Codex-Secondary-Window-Minutes"] = serde_json::json!(10080);
        both["headers"]["X-Codex-Secondary-Reset-At"] = serde_json::json!(900);
        let mut no_error_clock = error.clone();
        no_error_clock["error"]
            .as_object_mut()
            .unwrap()
            .remove("resets_at");
        for (payload, resets_at) in [
            (error, Some(500)),
            (both, Some(500)),
            (no_error_clock, None),
        ] {
            let limit = usage_limit_from_event(&payload).unwrap();
            assert_eq!(limit.window, None, "{payload}");
            assert_eq!(limit.resets_at, resets_at);
        }
    }

    #[test]
    fn untyped_error_envelope_preserves_quota_in_json_and_sse() {
        let error = serde_json::json!({"error":{"type":"usage_limit_reached", "message":"Synthetic limit"}});
        let json =
            usage_limit_from_response(error.to_string().as_bytes(), &[]).expect("JSON envelope");
        let sse = usage_limit_from_response(format!("data: {error}\n\n").as_bytes(), &[])
            .expect("SSE envelope");
        assert_eq!(sse, json);
        let failure = classify_event_failure(&error).unwrap();
        assert_eq!(failure.client_status(), 429);
        assert!(!failure.retryable());
    }

    #[test]
    fn completed_done_with_quota_in_error_field_is_not_an_authoritative_rejection() {
        let completed = serde_json::json!({"type":"response.done","response":{"status":"completed",
            "error":{"type":"usage_limit_reached"}
        }});
        assert!(usage_limit_from_event(&completed).is_none());
        assert!(
            usage_limit_from_response(format!("data: {completed}\n\n").as_bytes(), &[]).is_none()
        );
    }

    #[test]
    fn ignores_errors_that_are_not_usage_limits() {
        assert!(
            usage_limit_from_event(&serde_json::json!({
                "type": "error",
                "status_code": 429,
                "error": {
                    "type": "rate_limit_exceeded",
                    "message": "slow down",
                    "resets_at": 1788879437u64,
                    "resets_in_seconds": 60
                }
            }))
            .is_none()
        );
        assert!(
            usage_limit_from_event(&serde_json::json!({
                "type": "response.output_text.delta",
                "delta": "hello"
            }))
            .is_none()
        );
    }

    #[test]
    fn omits_claim_for_unknown_window_duration() {
        let mut payload = spent_five_hour_window();
        payload["headers"]["X-Codex-Primary-Window-Minutes"] = serde_json::json!(60);
        let limit = usage_limit_from_event(&payload).expect("usage limit");
        assert_eq!(limit.resets_at, Some(1788879437));
        assert_eq!(limit.window, None);
    }

    #[test]
    fn reads_usage_limit_from_http_body_and_headers() {
        let body = serde_json::to_vec(&serde_json::json!({
            "error": {
                "type": "usage_limit_reached",
                "message": "weekly limit reached",
                "resets_in_seconds": 90
            }
        }))
        .unwrap();
        let headers = vec![
            (
                "x-codex-secondary-reset-after-seconds".to_string(),
                "90".to_string(),
            ),
            (
                "x-codex-secondary-reset-at".to_string(),
                "1789466238".to_string(),
            ),
            (
                "x-codex-secondary-window-minutes".to_string(),
                "10080".to_string(),
            ),
        ];
        let limit = usage_limit_from_response(&body, &headers).expect("usage limit");
        assert_eq!(limit.message, "weekly limit reached");
        assert_eq!(limit.resets_at, Some(1789466238));
        assert_eq!(limit.window, Some(CodexLimitWindow::SevenDay));
    }

    #[test]
    fn parses_header_only_sse_quota_metadata_without_byte_matching() {
        let body = br#"data: {"type":"error","error":{"type":"usage_limit_reached","message":"weekly \"limit\" reached","resets_in_seconds":90}}

"#;
        let headers = vec![
            (
                "X-Codex-Secondary-Reset-After-Seconds".to_string(),
                "90".to_string(),
            ),
            (
                "X-Codex-Secondary-Reset-At".to_string(),
                "1789466238".to_string(),
            ),
            (
                "X-Codex-Secondary-Window-Minutes".to_string(),
                "10080".to_string(),
            ),
        ];

        let limit = usage_limit_from_response(body, &headers).expect("usage limit");
        assert_eq!(limit.message, "weekly \"limit\" reached");
        assert_eq!(limit.resets_at, Some(1789466238));
        assert_eq!(limit.window, Some(CodexLimitWindow::SevenDay));
    }

    #[test]
    fn ignores_quota_text_in_successful_buffered_events() {
        let body = br#"data: {"type":"response.output_text.delta","delta":"the text says \"usage_limit_reached\" but is not an error"}

data: {"type":"response.completed","response":{"status":"completed"}}

"#;
        let headers = vec![(
            "X-Codex-Secondary-Window-Minutes".to_string(),
            "10080".to_string(),
        )];

        assert!(usage_limit_from_response(body, &headers).is_none());
    }

    #[test]
    fn classifies_retryable_failure_kinds() {
        let overload = classify_event_failure(&serde_json::json!({
            "type": "response.failed",
            "response": {"error": {"type": "overloaded_error", "message": "busy"}}
        }))
        .unwrap();
        assert_eq!(overload.status, 529);
        assert!(overload.retryable());
    }

    #[test]
    fn rate_limit_snapshots_are_always_telemetry() {
        assert!(
            classify_event_failure(&serde_json::json!({
                "type": "codex.rate_limits",
                "rate_limits": {"limit_reached": true},
                "credits": {"has_credits": false, "unlimited": false}
            }))
            .is_none()
        );
    }

    #[test]
    fn ignores_informational_and_permanent_events() {
        assert!(
            classify_event_failure(&serde_json::json!({
                "type": "codex.rate_limits",
                "rate_limits": {"limit_reached": false}
            }))
            .is_none()
        );
        let failure = classify_event_failure(&serde_json::json!({
            "type": "error",
            "error": {"status": 400, "message": "bad request"}
        }))
        .unwrap();
        assert!(!failure.retryable());
    }

    #[test]
    fn classifies_progress_and_terminal_semantics() {
        assert_eq!(
            classify_stream_event(&serde_json::json!({"type":"response.created"})),
            CodexStreamEventKind::Control
        );
        assert_eq!(
            classify_stream_event(&serde_json::json!({
                "type":"response.output_item.added",
                "item":{"type":"function_call"}
            })),
            CodexStreamEventKind::Structural
        );
        assert_eq!(
            classify_stream_event(&serde_json::json!({
                "type":"response.function_call_arguments.delta",
                "delta":"{}"
            })),
            CodexStreamEventKind::Semantic
        );
        assert_eq!(
            classify_stream_event(&serde_json::json!({"type":"response.incomplete"})),
            CodexStreamEventKind::TerminalFailure
        );
        assert_eq!(
            classify_stream_event(&serde_json::json!({
                "type":"response.completed",
                "error": null,
                "response": {
                    "status":"failed",
                    "error":{"status":400,"code":"invalid_prompt","message":"rejected"}
                }
            })),
            CodexStreamEventKind::TerminalFailure
        );
    }

    #[test]
    fn nested_response_error_survives_null_top_level_error() {
        let failure = classify_event_failure(&serde_json::json!({
            "type":"response.completed",
            "error": null,
            "response": {
                "status":"failed",
                "error":{"status":400,"code":"invalid_prompt","message":"nested rejection"}
            }
        }))
        .unwrap();
        assert_eq!(failure.client_status(), 400);
        assert_eq!(failure.client_error_type(), "invalid_request_error");
        assert_eq!(failure.message, "nested rejection");
        assert!(!failure.retryable());
    }

    #[test]
    fn completed_event_with_nested_error_is_not_success() {
        let payload = serde_json::json!({
            "type":"response.completed",
            "error": null,
            "response": {
                "status":"completed",
                "error":{"status":502,"code":"server_error","message":"late failure"}
            }
        });
        let failure = classify_event_failure(&payload).unwrap();
        assert_eq!(failure.client_status(), 502);
        assert!(failure.retryable());
        assert_eq!(
            classify_stream_event(&payload),
            CodexStreamEventKind::TerminalFailure
        );
    }

    #[test]
    fn completed_event_with_nested_null_error_is_success() {
        let payload = serde_json::json!({
            "type":"response.completed",
            "error": null,
            "response": {"status":"completed", "error":null}
        });
        assert!(classify_event_failure(&payload).is_none());
        assert_eq!(
            classify_stream_event(&payload),
            CodexStreamEventKind::TerminalSuccess
        );
    }

    #[test]
    fn native_fatal_codes_are_not_retried_without_numeric_status() {
        for (code, status, error_type) in [
            ("context_length_exceeded", 413, "request_too_large"),
            ("cyber_policy", 400, "invalid_request_error"),
            ("invalid_prompt", 400, "invalid_request_error"),
            ("bio_policy", 400, "invalid_request_error"),
            ("insufficient_quota", 429, "rate_limit_error"),
            ("usage_not_included", 403, "permission_error"),
        ] {
            let failure = classify_event_failure(&serde_json::json!({
                "type":"response.failed",
                "response":{"status":"failed","error":{"code":code,"message":"rejected"}}
            }))
            .unwrap();
            assert!(!failure.retryable(), "{code}");
            assert_eq!(failure.client_status(), status, "{code}");
            assert_eq!(failure.client_error_type(), error_type, "{code}");
        }
    }

    #[test]
    fn native_overload_codes_remain_retryable_without_numeric_status() {
        for code in ["server_is_overloaded", "slow_down"] {
            let failure = classify_event_failure(&serde_json::json!({
                "type":"response.failed",
                "response":{"status":"failed","error":{"code":code,"message":"busy"}}
            }))
            .unwrap();
            assert!(failure.retryable(), "{code}");
            assert_eq!(failure.client_status(), 529, "{code}");
            assert_eq!(failure.client_error_type(), "overloaded_error", "{code}");
        }
    }

    #[test]
    fn context_window_code_overrides_generic_upstream_400() {
        let failure = classify_event_failure(&serde_json::json!({
            "type":"error",
            "status":400,
            "error":{"code":"context_length_exceeded","type":"invalid_request_error","message":"input exceeds context window"}
        }))
        .unwrap();
        assert!(!failure.retryable());
        assert_eq!(failure.explicit_status, Some(400));
        assert_eq!(failure.client_status(), 413);
        assert_eq!(failure.client_error_type(), "request_too_large");
    }

    #[test]
    fn codex_classifies_incomplete_terminals_as_failures() {
        let incomplete = serde_json::json!({
            "type":"response.incomplete",
            "response": {
                "status":"incomplete",
                "error":null,
                "incomplete_details":{"reason":"max_output_tokens"}
            }
        });
        assert!(response_is_incomplete_terminal(&incomplete));
        assert!(classify_event_failure(&incomplete).is_some());

        for rejected in [
            serde_json::json!({
                "type":"response.incomplete",
                "response":{"status":"incomplete","incomplete_details":{"reason":"content_filter"}}
            }),
            serde_json::json!({
                "type":"response.incomplete",
                "response":{"status":"incomplete","incomplete_details":{}}
            }),
            serde_json::json!({
                "type":"response.completed",
                "response":{"status":"completed","incomplete_details":{"reason":"max_output_tokens"}}
            }),
            serde_json::json!({
                "type":"response.incomplete",
                "response":{"status":null,"incomplete_details":{"reason":"max_output_tokens"}}
            }),
            serde_json::json!({
                "type":"response.incomplete",
                "response":{"status":123,"incomplete_details":{"reason":"max_output_tokens"}}
            }),
            serde_json::json!({
                "type":"response.incomplete",
                "response":{"status":"completed","incomplete_details":{"reason":"max_output_tokens"}}
            }),
            serde_json::json!({
                "type":"response.completed",
                "response":{"status":"completed","incomplete_details":{}}
            }),
        ] {
            assert!(response_is_incomplete_terminal(&rejected));
            assert!(classify_event_failure(&rejected).is_some());
        }
    }
}
