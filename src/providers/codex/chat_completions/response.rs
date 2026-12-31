use std::{collections::HashMap, ops::ControlFlow};

use http::StatusCode;
use serde_json::{Value, json};

use crate::providers::codex::{client::HttpSseDecoder, events::classify_event_failure};

use super::ChatError;

#[derive(Debug, Clone, Default)]
pub struct Usage {
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
}

impl Usage {
    pub fn value(&self) -> Value {
        json!({
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.prompt_tokens.saturating_add(self.completion_tokens),
        })
    }
}

#[derive(Debug, Clone)]
pub struct CompletionState {
    pub id: String,
    pub created: u64,
    pub model: String,
    pub text: String,
    pub usage: Usage,
    pub finish_reason: &'static str,
    pub completed: bool,
}

impl CompletionState {
    pub fn new(model: &str) -> Self {
        Self {
            id: format!("chatcmpl-{}", uuid::Uuid::new_v4().simple()),
            created: unix_seconds(),
            model: model.to_string(),
            text: String::new(),
            usage: Usage::default(),
            finish_reason: "stop",
            completed: false,
        }
    }

    pub fn observe(&mut self, event: &Value) -> Result<Option<String>, ChatError> {
        match checked_completion_event(event)? {
            CompletionEvent::Metadata(response) => self.update_metadata(response),
            CompletionEvent::Delta(delta) => {
                self.text.push_str(delta);
                return Ok(Some(delta.to_string()));
            }
            CompletionEvent::Terminal(response) => {
                self.update_metadata(response);
                self.completed = true;
            }
            CompletionEvent::Other => {}
        }
        Ok(None)
    }

    fn update_metadata(&mut self, response: &Value) {
        if let Some(id) = response.get("id").and_then(Value::as_str) {
            self.id = chat_completion_id(id);
        }
        if let Some(model) = response.get("model").and_then(Value::as_str) {
            self.model = model.to_string();
        }
        if let Some(created) = response
            .get("created_at")
            .or_else(|| response.get("created"))
            .and_then(Value::as_f64)
            .filter(|created| *created >= 0.0)
        {
            self.created = created as u64;
        }
        if let Some(usage) = response.get("usage") {
            self.usage.prompt_tokens = usage
                .get("input_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(self.usage.prompt_tokens);
            self.usage.completion_tokens = usage
                .get("output_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(self.usage.completion_tokens);
        }
    }
}

#[derive(Default)]
pub(super) struct TextProgress {
    item_indices: HashMap<String, u64>,
    item_ids: HashMap<u64, String>,
    first_address: Option<FirstTextAddress>,
    cursor: TextCursor,
}

impl TextProgress {
    fn output_index(&mut self, event: &Value) -> Option<u64> {
        let explicit = event["output_index"].as_u64();
        let item_id = event["item_id"].as_str();
        let nested_id = event.pointer("/item/id").and_then(Value::as_str);
        if item_id.zip(nested_id).is_some_and(|(a, b)| a != b) {
            return None;
        }
        let Some(id) = item_id.or(nested_id) else {
            return explicit;
        };
        let known = self.item_indices.get(id).copied();
        let output = explicit.or(known)?;
        if !self.matches_item_id(output, id) {
            return None;
        }
        if known.is_none() {
            self.item_indices.insert(id.to_owned(), output);
            self.item_ids.insert(output, id.to_owned());
        }
        Some(output)
    }

    fn matches_item_id(&self, output: u64, id: &str) -> bool {
        self.item_indices
            .get(id)
            .is_none_or(|&known| known == output)
            && self.item_ids.get(&output).is_none_or(|known| known == id)
    }

    fn observe_delta(&mut self, event: &Value, before: usize, end: usize) {
        if let Some(output) = self.output_index(event) {
            let content = event["content_index"].as_u64();
            if matches!(self.cursor, TextCursor::Unindexed)
                && before > 0
                && (output > 0 || content.is_some_and(|index| index > 0))
            {
                self.first_address = Some(FirstTextAddress {
                    output,
                    content,
                    start: before,
                    end,
                });
            } else if let Some(first) = &mut self.first_address
                && (first.output, first.content, first.end) == (output, content, before)
            {
                first.end = end;
            }
            self.cursor.observe_delta(output, content, before);
        } else if has_part_address(event) || matches!(self.cursor, TextCursor::At { .. }) {
            // The bytes are already committed, but their item is ambiguous.
            // Only a matching terminal snapshot can now extend them safely.
            self.cursor = TextCursor::Unordered;
        }
    }

    fn accepts_partial_snapshot(&self, output: Option<u64>) -> bool {
        self.first_address.is_none_or(|first| {
            // A partial snapshot cannot locate earlier unaddressed bytes.
            output
                .or(match self.cursor {
                    TextCursor::At { output, .. } => Some(output),
                    _ => None,
                })
                .is_some_and(|output| output > first.output)
        })
    }

    fn accepts_part_snapshot(&self, index: Option<(u64, u64)>, content_is_explicit: bool) -> bool {
        // If this item has multiple known parts, a cursor-derived index alone
        // cannot tell which part a snapshot describes.
        if !content_is_explicit
            && matches!(
                self.cursor,
                TextCursor::At {
                    content_indices: ContentIndices::Multiple,
                    ..
                }
            )
        {
            return false;
        }
        self.accepts_partial_snapshot(index.map(|(output, _)| output))
            // Within the same item, never treat a cursor-derived part index
            // as proof that a late snapshot belongs to the active part.
            || (content_is_explicit && matches!(
                (self.first_address, index, self.cursor),
                (
                    Some(first),
                    Some((output, content)),
                    TextCursor::At {
                        output: active,
                        part: Some((active_content, start)),
                        ..
                    },
                ) if output == active && content == active_content && start >= first.end
            ))
    }

    fn append_terminal_snapshot(&self, text: &mut String, output: &[Value]) {
        if output.iter().enumerate().any(|(index, item)| {
            item["id"]
                .as_str()
                .is_some_and(|id| !self.matches_item_id(index as u64, id))
        }) {
            return;
        }
        let mut cursor = self.cursor;
        if let Some(first) = self.first_address {
            let Some((resolved_item, resolved_part)) = first.locate(text, output) else {
                return;
            };
            if let TextCursor::At {
                output,
                item_start,
                part,
                ..
            } = &mut cursor
                && *output == first.output
            {
                *item_start = resolved_item;
                if let Some((_, start)) = part
                    && *start == first.start
                {
                    *start = resolved_part;
                }
            }
        }
        cursor.append_terminal(text, output);
    }

    fn text_index(&mut self, event: &Value) -> Option<(u64, u64)> {
        let output = self.output_index(event)?;
        let content = event["content_index"].as_u64().or(match self.cursor {
            TextCursor::At {
                output: active,
                part: Some((content, _)),
                ..
            } if active == output => Some(content),
            _ => None,
        })?;
        Some((output, content))
    }
}

fn has_part_address(event: &Value) -> bool {
    event["item_id"].is_string()
        || event["output_index"].is_u64()
        || event["content_index"].is_u64()
        || event.pointer("/item/id").is_some_and(Value::is_string)
}

// Evidence about the whole item, independent of whether the active part's
// starting byte offset is known. Missing indices never discard evidence.
#[derive(Clone, Copy)]
enum ContentIndices {
    Unknown,
    Single(u64),
    Multiple,
}

impl ContentIndices {
    fn observe(self, index: Option<u64>) -> Self {
        match (self, index) {
            (Self::Unknown, Some(index)) => Self::Single(index),
            (Self::Single(previous), Some(index)) if previous != index => Self::Multiple,
            _ => self,
        }
    }

    fn accepts_single(self, index: u64) -> bool {
        matches!(self.observe(Some(index)), Self::Single(_))
    }
}

// Keep the first known address separate from the preceding bytes and from
// the active cursor, which can move on before a full snapshot arrives.
#[derive(Clone, Copy)]
struct FirstTextAddress {
    output: u64,
    content: Option<u64>,
    start: usize,
    end: usize,
}

impl FirstTextAddress {
    fn locate(self, text: &str, output: &[Value]) -> Option<(usize, usize)> {
        let index = usize::try_from(self.output).ok()?;
        let item = output.get(index)?;
        let prefix_in_item =
            strip_snapshot_prefix(&text[..self.start], output_snapshot_text(&output[..index]))?;
        let item_start = self.start - prefix_in_item.len();
        let mut parts = message_text_parts(item).peekable();
        let Some(content) = self.content else {
            return snapshot_starts_with(&text[item_start..self.end], parts.map(|(_, text)| text))
                .then_some((item_start, item_start));
        };
        let earlier_parts =
            std::iter::from_fn(|| parts.next_if(|(index, _)| (*index as u64) < content))
                .map(|(_, text)| text);
        let prefix_in_part = strip_snapshot_prefix(prefix_in_item, earlier_parts)?;
        let part_start = self.start - prefix_in_part.len();
        let (index, snapshot) = parts.next()?;
        (index as u64 == content && snapshot.starts_with(&text[part_start..self.end]))
            .then_some((item_start, part_start))
    }
}

// Only the active text can be extended on an append-only stream. Without
// an exact part offset, the item's prefix can only identify a single part.
#[derive(Clone, Copy, Default)]
enum TextCursor {
    #[default]
    Unindexed,
    At {
        output: u64,
        item_start: usize,
        part: Option<(u64, usize)>, // (content index, byte offset)
        content_indices: ContentIndices,
    },
    Unordered,
}

impl TextCursor {
    fn observe_delta(&mut self, output: u64, content: Option<u64>, offset: usize) {
        let start_part = |start| content.map(|index| (index, start));
        let at = |item_start, part, indices: ContentIndices| Self::At {
            output,
            item_start,
            part,
            content_indices: indices.observe(content),
        };
        *self = match *self {
            Self::Unindexed => {
                let item_start = if output == 0 { 0 } else { offset };
                // The first output can still contain several parts. Any
                // preceding unaddressed bytes are not proven part of this one.
                let part_start = if content.is_some_and(|index| index > 0) {
                    offset
                } else {
                    item_start
                };
                at(item_start, start_part(part_start), ContentIndices::Unknown)
            }
            Self::At { output: active, .. } if output > active => {
                at(offset, start_part(offset), ContentIndices::Unknown)
            }
            Self::At {
                output: active,
                item_start,
                part,
                content_indices,
            } if output == active => match (part, content) {
                (Some((current, _)), Some(index)) if index > current => {
                    at(item_start, start_part(offset), content_indices)
                }
                (Some((current, _)), Some(index)) if index == current => return,
                // A later indexed delta cannot locate earlier unindexed bytes.
                (None, _) | (_, None) => at(item_start, None, content_indices),
                _ => Self::Unordered,
            },
            _ => Self::Unordered,
        };
    }

    fn append_item(&mut self, text: &mut String, output: u64, item: &Value) {
        if let Self::At {
            output: active,
            item_start,
            part: None,
            content_indices,
        } = *self
            && output == active
        {
            if let Some((content, snapshot)) = single_matching_text_part(item, content_indices) {
                self.append_suffix(text, Some((output, content)), item_start, snapshot);
            }
            return;
        }
        for (content, snapshot) in message_text_parts(item) {
            self.append_part(text, Some((output, content as u64)), snapshot);
        }
    }

    fn append_part(&mut self, text: &mut String, index: Option<(u64, u64)>, snapshot: &str) {
        let start = match *self {
            Self::Unindexed => 0,
            // A confirmed later item starts after all committed text, even
            // when the previous item's content index is unknown.
            Self::At { output, .. } if index.is_some_and(|(next, _)| next > output) => text.len(),
            Self::At {
                output,
                part: Some((content, start)),
                ..
            } => match index {
                None => start,
                Some(index) if index == (output, content) => start,
                Some(index) if index > (output, content) => text.len(),
                _ => return, // A prior part has already been emitted.
            },
            _ => return,
        };
        self.append_suffix(text, index, start, snapshot);
    }

    fn append_terminal(self, text: &mut String, output: &[Value]) {
        let Self::At {
            output: active,
            item_start,
            part,
            content_indices,
        } = self
        else {
            append_snapshot_tail(text, 0, output_snapshot_text(output), std::iter::empty());
            return;
        };
        let Ok(active) = usize::try_from(active) else {
            return;
        };
        let Some(item) = output.get(active) else {
            return;
        };
        // A terminal snapshot is a full response: its preceding items and
        // parts must agree up to the cursor, not just as flattened text.
        if !matches_snapshot(&text[..item_start], output_snapshot_text(&output[..active])) {
            return;
        }
        let later_items = output_snapshot_text(&output[active + 1..]);
        let mut parts = message_text_parts(item).peekable();
        let Some((content, start)) = part else {
            if matches!(content_indices, ContentIndices::Unknown) {
                // No part address to contradict, but the committed item text
                // must still match within this item, not across later items.
                append_snapshot_tail(text, item_start, parts.map(|(_, text)| text), later_items);
            } else if let Some((_, snapshot)) = single_matching_text_part(item, content_indices) {
                append_snapshot_tail(text, item_start, std::iter::once(snapshot), later_items);
            }
            return;
        };
        let earlier_parts =
            std::iter::from_fn(|| parts.next_if(|(index, _)| (*index as u64) < content))
                .map(|(_, text)| text);
        if !matches_snapshot(&text[item_start..start], earlier_parts) {
            return;
        }
        if let Some((_, snapshot)) = parts.next_if(|(index, _)| *index as u64 == content) {
            let later = parts.map(|(_, text)| text).chain(later_items);
            append_snapshot_tail(text, start, std::iter::once(snapshot), later);
        }
    }

    fn append_suffix(
        &mut self,
        text: &mut String,
        index: Option<(u64, u64)>,
        start: usize,
        snapshot: &str,
    ) {
        if let Some(suffix) = snapshot.strip_prefix(&text[start..]) {
            text.push_str(suffix);
            if let Some((output, content)) = index {
                let (item_start, content_indices) = match *self {
                    Self::At {
                        output: active,
                        item_start,
                        content_indices,
                        ..
                    } if active == output => (item_start, content_indices),
                    _ => (start, ContentIndices::Unknown),
                };
                *self = Self::At {
                    output,
                    item_start,
                    part: Some((content, start)),
                    content_indices: content_indices.observe(Some(content)),
                };
            }
        }
    }
}

impl CompletionState {
    pub(super) fn observe_with_snapshots(
        &mut self,
        event: &Value,
        progress: &mut TextProgress,
    ) -> Result<Option<String>, ChatError> {
        let before = self.text.len();
        if let Some(delta) = self.observe(event)? {
            if !delta.is_empty() {
                progress.observe_delta(event, before, self.text.len());
            }
            return Ok(Some(delta));
        }
        match event.get("type").and_then(Value::as_str) {
            Some("response.output_item.added") => {
                progress.output_index(event);
            }
            Some("response.output_text.done") => {
                let index = progress.text_index(event);
                if let Some(text) = event.get("text").and_then(Value::as_str)
                    && (index.is_some() || !has_part_address(event))
                    && progress.accepts_part_snapshot(index, event["content_index"].is_u64())
                {
                    progress.cursor.append_part(&mut self.text, index, text);
                }
            }
            Some("response.output_item.done") => {
                if let Some(output) = progress.output_index(event)
                    && progress.accepts_partial_snapshot(Some(output))
                {
                    progress
                        .cursor
                        .append_item(&mut self.text, output, &event["item"]);
                }
            }
            Some("response.completed" | "response.done") => {
                if let Some(output) = event.pointer("/response/output").and_then(Value::as_array) {
                    progress.append_terminal_snapshot(&mut self.text, output);
                }
            }
            _ => {}
        }
        Ok((self.text.len() > before).then(|| self.text[before..].to_string()))
    }
}

fn matches_snapshot<'a>(text: &str, parts: impl Iterator<Item = &'a str>) -> bool {
    strip_snapshot_prefix(text, parts).is_some_and(str::is_empty)
}

fn strip_snapshot_prefix<'a, 'b>(
    text: &'a str,
    mut parts: impl Iterator<Item = &'b str>,
) -> Option<&'a str> {
    parts.try_fold(text, |text, part| text.strip_prefix(part))
}

fn snapshot_starts_with<'a>(mut text: &str, parts: impl Iterator<Item = &'a str>) -> bool {
    for part in parts {
        if part.starts_with(text) {
            return true;
        }
        let Some(rest) = text.strip_prefix(part) else {
            return false;
        };
        text = rest;
    }
    text.is_empty()
}

// Only `parts` may overlap committed bytes; `later` starts after the cursor.
fn append_snapshot_tail<'a>(
    text: &mut String,
    start: usize,
    mut parts: impl Iterator<Item = &'a str>,
    later: impl Iterator<Item = &'a str>,
) {
    let mut seen = &text[start..];
    while let Some(part) = parts.next() {
        if let Some(remainder) = seen.strip_prefix(part) {
            seen = remainder;
        } else if let Some(suffix) = part.strip_prefix(seen) {
            text.push_str(suffix);
            text.extend(parts.chain(later));
            return;
        } else {
            return;
        }
    }
    if seen.is_empty() {
        text.extend(later);
    }
}

fn single_matching_text_part(item: &Value, indices: ContentIndices) -> Option<(u64, &str)> {
    let mut parts = message_output_text_parts(item);
    let (index, part) = parts.next()?;
    let index = index as u64;
    if parts.next().is_some() || !indices.accepts_single(index) {
        return None;
    }
    Some((index, part["text"].as_str()?))
}

fn output_snapshot_text(output: &[Value]) -> impl Iterator<Item = &str> {
    output
        .iter()
        .flat_map(message_text_parts)
        .map(|(_, text)| text)
}

fn message_text_parts(item: &Value) -> impl Iterator<Item = (usize, &str)> {
    message_output_text_parts(item)
        .filter_map(|(index, part)| part["text"].as_str().map(|text| (index, text)))
}

fn message_output_text_parts(item: &Value) -> impl Iterator<Item = (usize, &Value)> {
    item.get("content")
        .and_then(Value::as_array)
        .filter(|_| {
            item["type"] == "message" && item.get("role").is_none_or(|role| role == "assistant")
        })
        .into_iter()
        .flatten()
        .enumerate()
        .filter(|(_, part)| part["type"] == "output_text")
}

pub fn aggregate_sse(body: &[u8], requested_model: &str) -> Result<Value, ChatError> {
    let mut state = CompletionState::new(requested_model);
    let mut progress = TextProgress::default();
    // Freeze the completion at the first successful terminal. The buffered
    // body is already in memory, so still check later complete frames for errors.
    let failure = HttpSseDecoder::default()
        .visit(body, |event| {
            let Some(value) = event.payload else {
                return ControlFlow::Continue(());
            };
            let error = if state.completed {
                checked_completion_event(&value).err()
            } else {
                state.observe_with_snapshots(&value, &mut progress).err()
            };
            error.map_or(ControlFlow::Continue(()), ControlFlow::Break)
        })
        .map_err(|error| ChatError::upstream(error.message))?;
    if let ControlFlow::Break(error) = failure {
        return Err(error);
    }
    if !state.completed {
        return Err(incomplete_stream());
    }
    if state.text.is_empty() {
        return Err(ChatError::upstream("Codex completed without output text"));
    }
    Ok(completion_value(&state))
}

pub(super) fn incomplete_stream() -> ChatError {
    ChatError::upstream("Codex event stream ended before completion")
}

pub fn completion_value(state: &CompletionState) -> Value {
    json!({
        "id": state.id,
        "object": "chat.completion",
        "created": state.created,
        "model": state.model,
        "choices": [{
            "index": 0,
            "message": {"role":"assistant", "content":state.text},
            "finish_reason": state.finish_reason,
        }],
        "usage": state.usage.value(),
    })
}

enum CompletionEvent<'a> {
    Metadata(&'a Value),
    Delta(&'a str),
    Terminal(&'a Value),
    Other,
}

fn checked_completion_event(event: &Value) -> Result<CompletionEvent<'_>, ChatError> {
    if let Some(failure) = classify_event_failure(event) {
        let status =
            StatusCode::from_u16(failure.client_status()).unwrap_or(StatusCode::BAD_GATEWAY);
        return Err(ChatError::new(
            status,
            failure.client_error_type(),
            failure.message,
            None,
            None,
        ));
    }
    if event.get("error").is_some_and(|error| !error.is_null()) {
        return Err(event_error(event));
    }
    match event.get("type").and_then(Value::as_str) {
        Some("response.created" | "response.in_progress") => Ok(event
            .get("response")
            .map_or(CompletionEvent::Other, CompletionEvent::Metadata)),
        Some("response.output_text.delta") => event
            .get("delta")
            .and_then(Value::as_str)
            .map(CompletionEvent::Delta)
            .ok_or_else(|| ChatError::upstream("Codex output-text delta did not contain text")),
        Some("response.completed" | "response.done") => event
            .get("response")
            .map(CompletionEvent::Terminal)
            .ok_or_else(|| {
                ChatError::upstream("Codex completion event did not contain a response")
            }),
        _ => Ok(CompletionEvent::Other),
    }
}

pub fn event_error(event: &Value) -> ChatError {
    let message = event
        .pointer("/response/error/message")
        .or_else(|| event.pointer("/error/message"))
        .or_else(|| event.get("message"))
        .and_then(Value::as_str)
        .unwrap_or("Codex response generation failed");
    ChatError::upstream(message)
}

pub fn chat_completion_id(response_id: &str) -> String {
    if response_id.starts_with("chatcmpl-") {
        response_id.to_string()
    } else if let Some(suffix) = response_id.strip_prefix("resp_") {
        format!("chatcmpl-{suffix}")
    } else {
        format!("chatcmpl-{response_id}")
    }
}

fn unix_seconds() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregates_ordered_deltas_and_usage() {
        let body = b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"hel\"}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"lo\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_123\",\"model\":\"gpt-5.6-sol\",\"status\":\"completed\",\"usage\":{\"input_tokens\":4,\"output_tokens\":2}}}\n\n";
        let value = aggregate_sse(body, "requested").unwrap();
        assert_eq!(value["id"], "chatcmpl-123");
        assert_eq!(value["choices"][0]["message"]["content"], "hello");
        assert_eq!(value["usage"]["total_tokens"], 6);
    }

    fn aggregate_events(events: &[Value]) -> Result<Value, ChatError> {
        let wire: Vec<_> = events
            .iter()
            .flat_map(|event| crate::anthropic::sse::encode_sse_event(None, &event.to_string()))
            .collect();
        aggregate_sse(&wire, "test-model")
    }

    #[test]
    fn review_products_chat_separates_typed_snapshots_from_other_shapes() {
        let result = aggregate_events(&[
            json!({"type":"response.output_text.delta","delta":"hello"}),
            json!({"type":"response.output_text.done","text":"unrelated"}),
            json!({"type":"response.output_item.done","item":{"type":"function_call","name":"lookup","content":[{"type":"output_text","text":"not assistant text"}]}}),
            json!({"type":"response.completed","response":{
                "status":"completed","output_text":"hello convenience field", "output":[
                    {"type":"message","role":"user","content":[{"type":"output_text","text":"not assistant text"}]},
                    {"type":"message","role":"assistant","content":[{"type":"text","text":"not output text"}]}
                ]
            }}),
        ]).unwrap();
        assert_eq!(
            result["choices"][0]["message"],
            json!({"role":"assistant","content":"hello"})
        );
    }

    #[test]
    fn review_products_chat_recovers_ordered_text_parts_across_snapshots() {
        let result = aggregate_events(&[
            json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"hel"}),
            json!({"type":"response.output_text.done","output_index":0,"content_index":0,"text":"hello "}),
            json!({"type":"response.output_text.delta","output_index":0,"content_index":1,"delta":"wor"}),
            json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","content":[
                {"type":"output_text","text":"hello "},{"type":"output_text","text":"world"}
            ]}}),
            json!({"type":"response.done","response":{"status":"completed","output":[
                {"type":"message","content":[{"type":"output_text","text":"hello "},{"type":"output_text","text":"world"}]},
                {"type":"message","content":[{"type":"output_text","text":"!"}]}
            ]}}),
        ]).unwrap();
        assert_eq!(result["choices"][0]["message"]["content"], "hello world!");
    }

    #[test]
    fn incomplete_is_an_upstream_error() {
        let body = b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\ndata: {\"type\":\"response.incomplete\",\"response\":{\"status\":\"incomplete\"}}\n\n";
        let error = aggregate_sse(body, "model").unwrap_err();
        assert!(error.message.contains("Incomplete response"));
    }

    #[test]
    fn buffered_chat_preserves_typed_terminal_failure() {
        let body = b"data: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"input exceeds context window\"}}}\n\n";
        let error = aggregate_sse(body, "model").unwrap_err();
        assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(error.kind, "request_too_large");
        assert_eq!(error.message, "input exceeds context window");
    }

    #[test]
    fn rejects_failed_and_truncated_streams() {
        let failed = b"data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"bad generation\"}}}\n\n";
        assert!(
            aggregate_sse(failed, "model")
                .unwrap_err()
                .message
                .contains("bad generation")
        );
        let truncated =
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n";
        assert!(
            aggregate_sse(truncated, "model")
                .unwrap_err()
                .message
                .contains("before completion")
        );
    }
}
