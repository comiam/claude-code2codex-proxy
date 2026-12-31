use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use super::ContinuationOwner;

use super::translate::request::{ResponsesInputItem, ResponsesRequest};

const TTL_MS: u64 = 30 * 60 * 1000;
const MAX_STATES: usize = 10_000;

#[derive(Clone)]
struct ContinuationState {
    response_id: String,
    socket_id: u64,
    prompt_signature: String,
    transcript: Vec<ResponsesInputItem>,
    transcript_bytes: u64,
    updated_at: u64,
}

struct OwnerState {
    current_turn: u64,
    continuation: Option<ContinuationState>,
    updated_at: u64,
    lease: Weak<()>,
}

#[derive(Default)]
struct ContinuationRegistry {
    owners: HashMap<ContinuationOwner, OwnerState>,
    total_transcript_bytes: u64,
}

static REGISTRY: Mutex<Option<ContinuationRegistry>> = Mutex::new(None);
static NEXT_TURN_ID: AtomicU64 = AtomicU64::new(1);

#[cfg(test)]
static TEST_REGISTRY_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
pub(crate) fn lock_continuation_registry_for_tests() -> tokio::sync::MutexGuard<'static, ()> {
    TEST_REGISTRY_LOCK.blocking_lock()
}

#[cfg(test)]
pub(crate) async fn lock_continuation_registry_for_async_tests()
-> tokio::sync::MutexGuard<'static, ()> {
    TEST_REGISTRY_LOCK.lock().await
}

#[derive(Clone)]
pub struct ContinuationCandidate {
    pub turn_id: Option<u64>,
    pub previous_response_id: Option<String>,
    pub input_delta: Option<Vec<ResponsesInputItem>>,
    pub input_delta_count: usize,
    pub disabled_reason: Option<String>,
}

#[derive(Clone)]
pub(crate) struct ContinuationReservation {
    candidate: ContinuationCandidate,
    owner: Option<ContinuationOwner>,
    origin_socket_id: Option<u64>,
    pool_enabled: bool,
    record_transcript: bool,
    model: Option<String>,
    lease: Option<Arc<()>>,
}

impl ContinuationReservation {
    pub(crate) fn new(
        candidate: ContinuationCandidate,
        owner: Option<ContinuationOwner>,
        origin_socket_id: Option<u64>,
    ) -> Self {
        let enabled = candidate.turn_id.is_some();
        Self {
            pool_enabled: enabled,
            record_transcript: enabled,
            model: None,
            lease: None,
            candidate,
            owner,
            origin_socket_id,
        }
    }

    pub(crate) fn from_public_candidate(candidate: &ContinuationCandidate) -> Self {
        Self::new(candidate.clone(), None, None)
    }

    pub(crate) fn for_owner_turn(owner: Option<&ContinuationOwner>, turn_id: Option<u64>) -> Self {
        Self::new(
            ContinuationCandidate {
                turn_id,
                previous_response_id: None,
                input_delta: None,
                input_delta_count: 0,
                disabled_reason: None,
            },
            owner.cloned(),
            None,
        )
    }

    /// Keep the exact turn and its lease without cloning the request candidate.
    pub(super) fn cleanup_snapshot(&self) -> Self {
        let mut cleanup =
            Self::for_owner_turn(self.owner(), self.turn_id()).without_transcript_recording();
        cleanup.pool_enabled = self.pool_enabled;
        cleanup.lease = self.lease.clone();
        cleanup
    }

    pub(crate) fn without_transcript_recording(mut self) -> Self {
        self.record_transcript = false;
        self
    }

    pub(crate) fn records_transcript(&self) -> bool {
        self.record_transcript
    }

    pub(crate) fn pool_enabled(&self) -> bool {
        self.pool_enabled
    }

    pub(crate) fn model(&self) -> Option<&str> {
        self.model.as_deref()
    }

    pub(crate) fn candidate(&self) -> &ContinuationCandidate {
        &self.candidate
    }

    pub(crate) fn owner(&self) -> Option<&ContinuationOwner> {
        self.owner.as_ref()
    }

    pub(crate) fn turn_id(&self) -> Option<u64> {
        self.candidate.turn_id
    }

    pub(crate) fn origin_socket_id(&self) -> Option<u64> {
        self.origin_socket_id
    }

    pub(crate) fn into_candidate(self) -> ContinuationCandidate {
        self.candidate
    }

    pub(crate) fn full_context_retry(&self) -> Self {
        let mut candidate = self.candidate.clone();
        candidate.previous_response_id = None;
        candidate.input_delta = None;
        candidate.disabled_reason = Some("full_context_retry".to_string());
        let mut retry = self.clone();
        retry.candidate = candidate;
        retry.origin_socket_id = None;
        retry
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[deprecated(note = "use the owner-aware provider flow for typed conversation ownership")]
pub fn continuation_candidate(
    session_id: Option<&str>,
    body: &ResponsesRequest,
    enabled: bool,
) -> ContinuationCandidate {
    let owner = session_id.map(|session_id| ContinuationOwner::Main(session_id.to_owned()));
    continuation_candidate_inner(owner.as_ref(), body, enabled, "missing_session").into_candidate()
}

#[cfg(test)]
pub(crate) fn continuation_candidate_for_owner(
    owner: Option<&ContinuationOwner>,
    body: &ResponsesRequest,
    enabled: bool,
) -> ContinuationReservation {
    reserve_owner_request(owner, body, enabled, enabled)
}

pub(crate) fn reserve_owner_request(
    owner: Option<&ContinuationOwner>,
    body: &ResponsesRequest,
    previous_enabled: bool,
    reuse_enabled: bool,
) -> ContinuationReservation {
    let mut reservation =
        continuation_candidate_inner(owner, body, reuse_enabled, "missing_identity");
    reservation.pool_enabled = reuse_enabled && owner.is_some();
    reservation.record_transcript = previous_enabled && reuse_enabled;
    reservation.model = Some(body.model.clone());
    if !reservation.record_transcript {
        reservation.candidate.previous_response_id = None;
        reservation.candidate.input_delta = None;
        reservation.origin_socket_id = None;
        reservation.candidate.disabled_reason = Some(
            if reuse_enabled {
                "previous_response_disabled"
            } else {
                "websocket_reuse_disabled"
            }
            .into(),
        );
    }
    reservation
}

fn continuation_candidate_inner(
    owner: Option<&ContinuationOwner>,
    body: &ResponsesRequest,
    enabled: bool,
    missing_owner_reason: &str,
) -> ContinuationReservation {
    if !enabled {
        return ContinuationReservation::new(
            ContinuationCandidate {
                turn_id: None,
                previous_response_id: None,
                input_delta: None,
                input_delta_count: body.input.len(),
                disabled_reason: Some("disabled".to_string()),
            },
            owner.cloned(),
            None,
        );
    }

    let Some(owner) = owner else {
        return ContinuationReservation::new(
            ContinuationCandidate {
                turn_id: None,
                previous_response_id: None,
                input_delta: None,
                input_delta_count: body.input.len(),
                disabled_reason: Some(missing_owner_reason.to_string()),
            },
            None,
            None,
        );
    };

    let turn_id = NEXT_TURN_ID.fetch_add(1, Ordering::Relaxed);
    let now = now_ms();
    let lease = Arc::new(());
    let (state, superseded_turn) = {
        let mut guard = REGISTRY.lock().unwrap();
        let registry = guard.get_or_insert_with(ContinuationRegistry::default);
        let existing = registry.owners.remove(owner);
        let superseded_turn = existing.is_some();
        let state = existing.and_then(|owner| owner.continuation);
        if let Some(state) = &state {
            registry.total_transcript_bytes = registry
                .total_transcript_bytes
                .saturating_sub(state.transcript_bytes);
        }
        registry.owners.insert(
            owner.clone(),
            OwnerState {
                current_turn: turn_id,
                continuation: None,
                updated_at: now,
                lease: Arc::downgrade(&lease),
            },
        );
        evict_oldest(registry);
        (state, superseded_turn)
    };

    let mut reservation =
        continuation_candidate_from_state(owner, turn_id, body, state, superseded_turn, now);
    reservation.lease = Some(lease);
    reservation
}

fn continuation_candidate_from_state(
    owner: &ContinuationOwner,
    turn_id: u64,
    body: &ResponsesRequest,
    state: Option<ContinuationState>,
    superseded_turn: bool,
    now: u64,
) -> ContinuationReservation {
    let state = match state {
        Some(state) if now.saturating_sub(state.updated_at) <= TTL_MS => state,
        Some(_) | None => {
            return ContinuationReservation::new(
                ContinuationCandidate {
                    turn_id: Some(turn_id),
                    previous_response_id: None,
                    input_delta: None,
                    input_delta_count: body.input.len(),
                    disabled_reason: Some(if superseded_turn {
                        "superseded_turn".to_string()
                    } else {
                        "missing_state".to_string()
                    }),
                },
                Some(owner.clone()),
                None,
            );
        }
    };

    let signature = prompt_signature(body);
    if signature != state.prompt_signature {
        return ContinuationReservation::new(
            ContinuationCandidate {
                turn_id: Some(turn_id),
                previous_response_id: None,
                input_delta: None,
                input_delta_count: body.input.len(),
                disabled_reason: Some("prompt_changed".to_string()),
            },
            Some(owner.clone()),
            None,
        );
    }

    let Some(suffix) = input_suffix_after_prefix(&body.input, &state.transcript) else {
        return ContinuationReservation::new(
            ContinuationCandidate {
                turn_id: Some(turn_id),
                previous_response_id: None,
                input_delta: None,
                input_delta_count: body.input.len(),
                disabled_reason: Some("not_append_only".to_string()),
            },
            Some(owner.clone()),
            None,
        );
    };

    if suffix.is_empty() {
        return ContinuationReservation::new(
            ContinuationCandidate {
                turn_id: Some(turn_id),
                previous_response_id: None,
                input_delta: None,
                input_delta_count: 0,
                disabled_reason: Some("empty_delta".to_string()),
            },
            Some(owner.clone()),
            None,
        );
    }

    ContinuationReservation::new(
        ContinuationCandidate {
            turn_id: Some(turn_id),
            previous_response_id: Some(state.response_id),
            input_delta_count: suffix.len(),
            input_delta: Some(suffix),
            disabled_reason: None,
        },
        Some(owner.clone()),
        Some(state.socket_id),
    )
}

#[deprecated(note = "recording without typed socket provenance is not reusable")]
pub fn record_continuation(
    session_id: Option<&str>,
    turn_id: Option<u64>,
    request_body: &ResponsesRequest,
    response_id: Option<&str>,
    output_items: &[ResponsesInputItem],
) {
    let owner = session_id.map(|session_id| ContinuationOwner::Main(session_id.to_owned()));
    let reservation = ContinuationReservation::new(
        ContinuationCandidate {
            turn_id,
            previous_response_id: None,
            input_delta: None,
            input_delta_count: request_body.input.len(),
            disabled_reason: Some("legacy_recording_without_socket".to_string()),
        },
        owner,
        None,
    );
    record_continuation_for_owner(&reservation, request_body, response_id, None, output_items);
}

pub(crate) fn record_continuation_for_owner(
    reservation: &ContinuationReservation,
    request_body: &ResponsesRequest,
    response_id: Option<&str>,
    socket_id: Option<u64>,
    output_items: &[ResponsesInputItem],
) {
    if !reservation.record_transcript {
        return;
    }
    let (owner, turn_id) = match (reservation.owner(), reservation.turn_id()) {
        (Some(owner), Some(turn_id)) => (owner, turn_id),
        _ => return,
    };

    let (response_id, socket_id) = match (response_id, socket_id) {
        (Some(response_id), Some(socket_id)) if socket_id != 0 => {
            (response_id.to_string(), socket_id)
        }
        _ => {
            abort_continuation_inner(Some(owner), Some(turn_id));
            return;
        }
    };
    let mut transcript: Vec<ResponsesInputItem> = request_body.input.clone();
    transcript.extend_from_slice(output_items);
    let signature = prompt_signature(request_body);
    let metadata_bytes = signature.len().saturating_add(response_id.len()) as u64;
    let owner_budget = crate::config::codex_cache_policy().owner_bytes;

    let Ok(Some(transcript_bytes)) = super::translate::request::bounded_json_size(
        &transcript,
        owner_budget.saturating_sub(metadata_bytes) as usize,
    ) else {
        discard_transcript_for_turn(owner, turn_id);
        return;
    };

    let state = ContinuationState {
        response_id,
        socket_id,
        prompt_signature: signature,
        transcript,
        // Serialized transcript plus retained signature and response ID.
        transcript_bytes: transcript_bytes as u64 + metadata_bytes,
        updated_at: now_ms(),
    };

    let mut guard = REGISTRY.lock().unwrap();
    let Some(registry) = guard.as_mut() else {
        return;
    };
    let Some(owner_state) = registry.owners.get_mut(owner) else {
        return;
    };
    if owner_state.current_turn != turn_id {
        return;
    }
    owner_state.updated_at = state.updated_at;
    if let Some(existing) = owner_state.continuation.replace(state) {
        registry.total_transcript_bytes = registry
            .total_transcript_bytes
            .saturating_sub(existing.transcript_bytes);
    }
    registry.total_transcript_bytes += transcript_bytes as u64 + metadata_bytes;
    evict_oldest(registry);
}

#[deprecated(note = "use the owner-aware provider flow for typed conversation ownership")]
pub fn abort_continuation(session_id: Option<&str>, turn_id: Option<u64>) {
    let owner = session_id.map(|session_id| ContinuationOwner::Main(session_id.to_owned()));
    abort_continuation_inner(owner.as_ref(), turn_id);
}

pub(crate) fn abort_continuation_for_owner(reservation: &ContinuationReservation) {
    abort_continuation_inner(reservation.owner(), reservation.turn_id());
}

fn abort_continuation_inner(owner: Option<&ContinuationOwner>, turn_id: Option<u64>) {
    let (Some(owner), Some(turn_id)) = (owner, turn_id) else {
        return;
    };
    let mut guard = REGISTRY.lock().unwrap();
    let Some(registry) = guard.as_mut() else {
        return;
    };
    if registry
        .owners
        .get(owner)
        .is_some_and(|state| state.current_turn == turn_id)
        && let Some(state) = registry.owners.remove(owner)
        && let Some(continuation) = state.continuation
    {
        registry.total_transcript_bytes = registry
            .total_transcript_bytes
            .saturating_sub(continuation.transcript_bytes);
    }
}

#[deprecated(note = "use the owner-aware provider flow for typed conversation ownership")]
pub fn if_current_turn<T>(
    session_id: Option<&str>,
    turn_id: Option<u64>,
    action: impl FnOnce() -> T,
) -> Option<T> {
    let owner = session_id.map(|session_id| ContinuationOwner::Main(session_id.to_owned()));
    if_current_turn_inner(owner.as_ref(), turn_id, action)
}

pub(crate) fn if_current_turn_for_owner<T>(
    reservation: &ContinuationReservation,
    action: impl FnOnce() -> T,
) -> Option<T> {
    if_current_turn_inner(reservation.owner(), reservation.turn_id(), action)
}

fn if_current_turn_inner<T>(
    owner: Option<&ContinuationOwner>,
    turn_id: Option<u64>,
    action: impl FnOnce() -> T,
) -> Option<T> {
    let (Some(owner), Some(turn_id)) = (owner, turn_id) else {
        return None;
    };
    let guard = REGISTRY.lock().unwrap();
    let current = guard
        .as_ref()
        .and_then(|registry| registry.owners.get(owner))
        .is_some_and(|state| state.current_turn == turn_id);
    current.then(action)
}

#[deprecated(note = "use the owner-aware provider flow for typed conversation ownership")]
pub fn with_current_turn(
    session_id: Option<&str>,
    turn_id: Option<u64>,
    action: impl FnOnce(),
) -> bool {
    let owner = session_id.map(|session_id| ContinuationOwner::Main(session_id.to_owned()));
    if_current_turn_inner(owner.as_ref(), turn_id, action).is_some()
}

pub(crate) fn with_current_turn_for_owner(
    reservation: &ContinuationReservation,
    action: impl FnOnce(),
) -> bool {
    if_current_turn_for_owner(reservation, action).is_some()
}

#[deprecated(note = "use the owner-aware provider flow for typed conversation ownership")]
pub fn is_current_turn(session_id: Option<&str>, turn_id: Option<u64>) -> bool {
    let owner = session_id.map(|session_id| ContinuationOwner::Main(session_id.to_owned()));
    is_current_turn_inner(owner.as_ref(), turn_id)
}

#[allow(dead_code)]
pub(crate) fn is_current_turn_for_owner(reservation: &ContinuationReservation) -> bool {
    is_current_turn_inner(reservation.owner(), reservation.turn_id())
}

fn is_current_turn_inner(owner: Option<&ContinuationOwner>, turn_id: Option<u64>) -> bool {
    let (Some(owner), Some(turn_id)) = (owner, turn_id) else {
        return false;
    };
    let guard = REGISTRY.lock().unwrap();
    guard
        .as_ref()
        .and_then(|registry| registry.owners.get(owner))
        .is_some_and(|state| state.current_turn == turn_id)
}

#[deprecated(note = "use the owner-aware provider flow for typed conversation ownership")]
pub fn clear_continuation(session_id: Option<&str>) {
    let owner = session_id.map(|session_id| ContinuationOwner::Main(session_id.to_owned()));
    clear_continuation_for_owner(owner.as_ref());
}

pub(crate) fn clear_continuation_for_owner(owner: Option<&ContinuationOwner>) {
    let Some(owner) = owner else {
        return;
    };
    let mut guard = REGISTRY.lock().unwrap();
    let Some(registry) = guard.as_mut() else {
        return;
    };
    if let Some(state) = registry.owners.remove(owner)
        && let Some(continuation) = state.continuation
    {
        registry.total_transcript_bytes = registry
            .total_transcript_bytes
            .saturating_sub(continuation.transcript_bytes);
    }
}

#[deprecated(note = "use the owner-aware test helper for typed conversation ownership")]
pub fn has_continuation_for_tests(session_id: &str) -> bool {
    let owner = ContinuationOwner::Main(session_id.to_owned());
    has_continuation_for_owner_for_tests(&owner)
}

pub(crate) fn has_continuation_for_owner_for_tests(owner: &ContinuationOwner) -> bool {
    let guard = REGISTRY.lock().unwrap();
    guard
        .as_ref()
        .and_then(|registry| registry.owners.get(owner))
        .is_some_and(|state| state.continuation.is_some())
}

pub fn clear_all_continuations_for_tests() {
    let mut guard = REGISTRY.lock().unwrap();
    *guard = None;
}

fn input_suffix_after_prefix(
    input: &[ResponsesInputItem],
    prefix: &[ResponsesInputItem],
) -> Option<Vec<ResponsesInputItem>> {
    if prefix.len() > input.len() {
        return None;
    }
    for i in 0..prefix.len() {
        if !input_items_equivalent(&input[i], &prefix[i]) {
            return None;
        }
    }
    Some(input[prefix.len()..].to_vec())
}

/// Compares two transcript items for continuation prefix purposes.
///
/// `function_call.arguments` is a JSON string that is asymmetric across the two
/// sides: the recorded transcript keeps the raw text the model streamed, while
/// the next request re-serializes the client's parsed tool input (sorted keys,
/// no whitespace). Compare those two as JSON values so a purely textual
/// difference does not break an otherwise append-only prefix.
fn input_items_equivalent(a: &ResponsesInputItem, b: &ResponsesInputItem) -> bool {
    match (a, b) {
        (
            ResponsesInputItem::FunctionCall {
                call_id: a_call_id,
                name: a_name,
                arguments: a_arguments,
            },
            ResponsesInputItem::FunctionCall {
                call_id: b_call_id,
                name: b_name,
                arguments: b_arguments,
            },
        ) => {
            a_call_id == b_call_id
                && a_name == b_name
                && (a_arguments == b_arguments
                    || matches!(
                        (
                            serde_json::from_str::<serde_json::Value>(a_arguments),
                            serde_json::from_str::<serde_json::Value>(b_arguments),
                        ),
                        (Ok(a_value), Ok(b_value)) if a_value == b_value
                    ))
        }
        _ => a == b,
    }
}

fn prompt_signature(body: &ResponsesRequest) -> String {
    let value = serde_json::to_value(body.non_input()).expect("non-input request serializes");
    stable_json(&value)
}

fn stable_json(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Null => "null".to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => serde_json::to_string(s).unwrap_or_default(),
        serde_json::Value::Array(arr) => {
            let items: Vec<String> = arr.iter().map(stable_json).collect();
            format!("[{}]", items.join(","))
        }
        serde_json::Value::Object(obj) => {
            let mut entries: Vec<(&String, &serde_json::Value)> = obj.iter().collect();
            entries.sort_by_key(|(a, _)| *a);
            let items: Vec<String> = entries
                .iter()
                .map(|(k, v)| {
                    format!(
                        "{}:{}",
                        serde_json::to_string(k).unwrap_or_default(),
                        stable_json(v)
                    )
                })
                .collect();
            format!("{{{}}}", items.join(","))
        }
    }
}

fn evict_oldest(registry: &mut ContinuationRegistry) {
    // Byte pressure removes optional transcripts, never ownership/publication
    // fences. A checked-out socket may still belong to one of these turns.
    while registry.total_transcript_bytes > crate::config::codex_cache_policy().total_bytes {
        let owner = registry
            .owners
            .iter()
            .filter(|(_, state)| state.continuation.is_some())
            .min_by_key(|(_, state)| state.updated_at)
            .map(|(owner, _)| owner.clone());
        let Some(owner) = owner else {
            break;
        };
        if let Some(continuation) = registry
            .owners
            .get_mut(&owner)
            .and_then(|state| state.continuation.take())
        {
            registry.total_transcript_bytes = registry
                .total_transcript_bytes
                .saturating_sub(continuation.transcript_bytes);
        }
    }
    // Metadata maintenance skips active reservations. Byte eviction above is
    // independent of metadata/leases and never clears their turn fence.
    evict_inactive_owners(registry, now_ms(), MAX_STATES);
}

fn evict_inactive_owners(registry: &mut ContinuationRegistry, now: u64, max_states: usize) {
    let total = &mut registry.total_transcript_bytes;
    registry.owners.retain(|_, state| {
        let keep =
            state.lease.strong_count() != 0 || now.saturating_sub(state.updated_at) <= TTL_MS;
        if !keep && let Some(history) = &state.continuation {
            *total -= history.transcript_bytes;
        }
        keep
    });
    while registry.owners.len() > max_states {
        let oldest = registry
            .owners
            .iter()
            .filter(|(_, state)| state.lease.strong_count() == 0)
            .min_by_key(|(_, state)| state.updated_at)
            .map(|(owner, _)| owner.clone());
        let Some(oldest) = oldest else {
            break;
        };
        if let Some(state) = registry.owners.remove(&oldest)
            && let Some(history) = state.continuation
        {
            registry.total_transcript_bytes -= history.transcript_bytes;
        }
    }
}

fn discard_transcript_for_turn(owner: &ContinuationOwner, turn_id: u64) {
    let mut guard = REGISTRY.lock().unwrap();
    if let Some(registry) = guard.as_mut()
        && let Some(state) = registry.owners.get_mut(owner)
        && state.current_turn == turn_id
        && let Some(continuation) = state.continuation.take()
    {
        registry.total_transcript_bytes -= continuation.transcript_bytes;
    }
}

#[cfg(test)]
mod tests {
    use super::super::translate::request::ResponsesFunctionCallOutput;
    use super::*;
    use serde_json::json;

    fn lock_registry() -> tokio::sync::MutexGuard<'static, ()> {
        let guard = lock_continuation_registry_for_tests();
        clear_all_continuations_for_tests();
        guard
    }

    fn main_owner(session_id: &str) -> ContinuationOwner {
        ContinuationOwner::Main(session_id.to_string())
    }

    fn agent_owner(session_id: &str, agent_id: &str) -> ContinuationOwner {
        ContinuationOwner::Agent(session_id.to_string(), agent_id.to_string())
    }

    fn input(text: &str) -> ResponsesInputItem {
        ResponsesInputItem::Message {
            role: "user".to_string(),
            content: vec![
                super::super::translate::request::ResponsesContentPart::InputText {
                    text: text.to_string(),
                },
            ],
        }
    }

    fn request_with_input(
        input: Vec<ResponsesInputItem>,
        extra: Option<serde_json::Value>,
    ) -> ResponsesRequest {
        let mut fields = serde_json::Map::new();
        fields.insert("model".into(), json!("gpt-5.5"));
        fields.insert("input".into(), json!(input));
        fields.insert("store".into(), json!(false));
        fields.insert("stream".into(), json!(true));
        fields.insert("text".into(), json!({"verbosity": "low"}));
        fields.insert("parallel_tool_calls".into(), json!(true));
        if let Some(extras) = extra
            && let Some(obj) = extras.as_object()
        {
            for (key, value) in obj {
                fields.insert(key.clone(), value.clone());
            }
        }
        serde_json::from_value(serde_json::Value::Object(fields)).unwrap()
    }

    fn start_and_record(owner: &ContinuationOwner, request: &ResponsesRequest, response_id: &str) {
        let reservation = continuation_candidate_for_owner(Some(owner), request, true);
        record_continuation_for_owner(&reservation, request, Some(response_id), Some(1), &[]);
    }

    #[test]
    fn compact_recording_opt_out_keeps_parent_and_owner() {
        let _registry_guard = lock_registry();
        for owner in [
            main_owner("compact-main"),
            agent_owner("compact-main", "agent"),
        ] {
            let initial = request_with_input(vec![input("old history")], None);
            start_and_record(&owner, &initial, "resp_old");
            let compact = request_with_input(vec![input("old history"), input("compact")], None);
            let reservation = reserve_owner_request(Some(&owner), &compact, true, true);
            let lease = reservation.lease.clone().unwrap();
            let turn_id = reservation.turn_id();
            let reservation = reservation.without_transcript_recording();

            assert_eq!(
                reservation.candidate().previous_response_id.as_deref(),
                Some("resp_old")
            );
            assert_eq!(
                reservation.candidate().input_delta,
                Some(vec![input("compact")])
            );
            assert_eq!(reservation.candidate().input_delta_count, 1);
            assert_eq!(reservation.origin_socket_id(), Some(1));
            assert_eq!(reservation.owner(), Some(&owner));
            assert!(reservation.pool_enabled());
            assert_eq!(reservation.model(), Some("gpt-5.5"));
            assert!(Arc::ptr_eq(reservation.lease.as_ref().unwrap(), &lease));
            assert_eq!(reservation.turn_id(), turn_id);
            record_continuation_for_owner(
                &reservation,
                &compact,
                Some("resp_compact"),
                Some(1),
                &[input("summary")],
            );
            assert!(is_current_turn_for_owner(&reservation));
            assert!(
                !has_continuation_for_owner_for_tests(&owner),
                "compact must not retain the old transcript or summary for continuation"
            );
            assert_eq!(
                REGISTRY
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .total_transcript_bytes,
                0
            );
        }
    }

    #[test]
    fn total_budget_evicts_transcripts_without_losing_current_owner_turn() {
        let _registry_guard = lock_registry();
        let request = request_with_input(vec![input("small")], None);
        let oldest = main_owner("budget-0");
        let oldest_turn = continuation_candidate_for_owner(Some(&oldest), &request, true);
        record_continuation_for_owner(&oldest_turn, &request, Some("resp"), Some(1), &[]);
        for index in 1..3 {
            start_and_record(&main_owner(&format!("budget-{index}")), &request, "resp");
        }
        // Test eviction with accounted weights, without allocating a 128 MiB cache.
        let budget = crate::config::codex_cache_policy().total_bytes;
        {
            let mut guard = REGISTRY.lock().unwrap();
            let registry = guard.as_mut().unwrap();
            registry.total_transcript_bytes = 0;
            let oldest_updated_at = now_ms();
            for index in 0..3 {
                let owner_state = registry
                    .owners
                    .get_mut(&main_owner(&format!("budget-{index}")))
                    .unwrap();
                // Eviction orders owners; distinct outer timestamps avoid
                // same-millisecond ties in the HashMap iteration order.
                owner_state.updated_at = oldest_updated_at + index;
                let state = owner_state.continuation.as_mut().unwrap();
                state.transcript_bytes = budget / 2 + 1;
                state.updated_at = owner_state.updated_at;
                registry.total_transcript_bytes += state.transcript_bytes;
            }
            evict_oldest(registry);
        }
        assert!(!has_continuation_for_owner_for_tests(&oldest));
        assert!(
            is_current_turn_for_owner(&oldest_turn),
            "history eviction must preserve the publication fence"
        );
        assert!(
            REGISTRY
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .total_transcript_bytes
                <= budget
        );
        let next = continuation_candidate_for_owner(Some(&oldest), &request, true);
        assert!(next.candidate().previous_response_id.is_none());
        assert!(next.candidate().input_delta.is_none());
        assert_eq!(request.input, vec![input("small")]);
    }

    #[test]
    fn owner_budget_rejection_preserves_turn_for_healthy_socket_publication() {
        let _registry_guard = lock_registry();
        let owner = main_owner("large-owner");
        let request = request_with_input(
            vec![input(&"x".repeat(
                crate::config::codex_cache_policy().owner_bytes as usize,
            ))],
            None,
        );
        let reservation = continuation_candidate_for_owner(Some(&owner), &request, true);
        record_continuation_for_owner(&reservation, &request, Some("resp"), Some(1), &[]);
        assert!(!has_continuation_for_owner_for_tests(&owner));
        assert!(is_current_turn_for_owner(&reservation));
    }

    #[test]
    fn cloned_reservation_preserves_metadata_fence_until_final_drop() {
        let _registry_guard = lock_registry();
        let owner = main_owner("active-owner");
        let request = request_with_input(vec![input("small")], None);
        let reservation = continuation_candidate_for_owner(Some(&owner), &request, true);
        let clone = reservation.clone();
        drop(reservation);
        {
            let mut guard = REGISTRY.lock().unwrap();
            let registry = guard.as_mut().unwrap();
            registry.owners.get_mut(&owner).unwrap().updated_at = 0;
            evict_oldest(registry);
        }
        assert!(is_current_turn_for_owner(&clone));
        drop(clone);
        let mut guard = REGISTRY.lock().unwrap();
        evict_oldest(guard.as_mut().unwrap());
        assert!(!guard.as_ref().unwrap().owners.contains_key(&owner));
    }

    #[test]
    fn metadata_count_pressure_preserves_active_reservations_and_uses_inactive_lru() {
        let _registry_guard = lock_registry();
        let request = request_with_input(vec![input("small")], None);
        let active_owner = main_owner("active");
        let active = continuation_candidate_for_owner(Some(&active_owner), &request, true);
        for owner in [main_owner("inactive-old"), main_owner("inactive-new")] {
            start_and_record(&owner, &request, "resp");
        }
        let mut guard = REGISTRY.lock().unwrap();
        let registry = guard.as_mut().unwrap();
        let now = now_ms();
        registry
            .owners
            .get_mut(&main_owner("inactive-old"))
            .unwrap()
            .updated_at = now - 2;
        registry
            .owners
            .get_mut(&main_owner("inactive-new"))
            .unwrap()
            .updated_at = now - 1;
        evict_inactive_owners(registry, now, 2);
        assert!(registry.owners.contains_key(&active_owner));
        assert!(!registry.owners.contains_key(&main_owner("inactive-old")));
        assert!(registry.owners.contains_key(&main_owner("inactive-new")));
        evict_inactive_owners(registry, now, 0);
        assert_eq!(
            registry.owners.len(),
            1,
            "active reservations can exceed metadata capacity"
        );
        assert_eq!(registry.total_transcript_bytes, 0);
        drop(guard);
        assert!(is_current_turn_for_owner(&active));
    }

    #[test]
    fn retained_signature_counts_toward_owner_budget() {
        let _registry_guard = lock_registry();
        let owner = main_owner("large-signature");
        let request = request_with_input(
            vec![input("small")],
            Some(
                json!({"instructions": "x".repeat(crate::config::codex_cache_policy().owner_bytes as usize)}),
            ),
        );
        let reservation = continuation_candidate_for_owner(Some(&owner), &request, true);
        record_continuation_for_owner(&reservation, &request, Some("resp"), Some(1), &[]);
        assert!(!has_continuation_for_owner_for_tests(&owner));
        assert!(is_current_turn_for_owner(&reservation));
    }

    #[test]
    #[allow(deprecated)]
    fn disabled_and_missing_identity_requests_are_stateless() {
        let _registry_guard = lock_registry();
        let request = request_with_input(vec![input("one")], None);
        let owner = main_owner("session-a");

        let disabled = continuation_candidate_for_owner(Some(&owner), &request, false);
        assert_eq!(disabled.owner(), Some(&owner));
        assert_eq!(disabled.turn_id(), None);
        assert_eq!(disabled.candidate().input_delta_count, request.input.len());
        assert_eq!(
            disabled.candidate().disabled_reason.as_deref(),
            Some("websocket_reuse_disabled")
        );

        let missing = continuation_candidate_for_owner(None, &request, true);
        assert_eq!(missing.owner(), None);
        assert_eq!(missing.turn_id(), None);
        assert_eq!(missing.candidate().input_delta_count, request.input.len());
        assert_eq!(
            missing.candidate().disabled_reason.as_deref(),
            Some("missing_identity")
        );

        let legacy_missing = continuation_candidate(None, &request, true);
        assert_eq!(
            legacy_missing.disabled_reason.as_deref(),
            Some("missing_session")
        );
    }

    #[test]
    fn sibling_agents_reserve_and_publish_independently() {
        let _registry_guard = lock_registry();
        let sibling_one = agent_owner("session-a", "agent-one");
        let sibling_two = agent_owner("session-a", "agent-two");
        let first_request = request_with_input(vec![input("one")], None);

        let first = continuation_candidate_for_owner(Some(&sibling_one), &first_request, true);
        let second = continuation_candidate_for_owner(Some(&sibling_two), &first_request, true);
        assert_ne!(first.turn_id(), second.turn_id());
        record_continuation_for_owner(&first, &first_request, Some("resp_one"), Some(11), &[]);
        record_continuation_for_owner(&second, &first_request, Some("resp_two"), Some(22), &[]);
        assert!(has_continuation_for_owner_for_tests(&sibling_one));
        assert!(has_continuation_for_owner_for_tests(&sibling_two));

        let next_request = request_with_input(vec![input("one"), input("two")], None);
        let first_next = continuation_candidate_for_owner(Some(&sibling_one), &next_request, true);
        let second_next = continuation_candidate_for_owner(Some(&sibling_two), &next_request, true);
        assert_eq!(
            first_next.candidate().previous_response_id.as_deref(),
            Some("resp_one")
        );
        assert_eq!(first_next.origin_socket_id(), Some(11));
        assert_eq!(
            second_next.candidate().previous_response_id.as_deref(),
            Some("resp_two")
        );
        assert_eq!(second_next.origin_socket_id(), Some(22));
    }

    #[test]
    fn different_owner_completion_order_cannot_interfere() {
        let _registry_guard = lock_registry();
        let main = main_owner("session-a");
        let agent = agent_owner("session-a", "agent-a");
        let request = request_with_input(vec![input("one")], None);
        let main_reservation = continuation_candidate_for_owner(Some(&main), &request, true);
        let agent_reservation = continuation_candidate_for_owner(Some(&agent), &request, true);

        record_continuation_for_owner(
            &agent_reservation,
            &request,
            Some("resp_agent"),
            Some(1),
            &[],
        );
        record_continuation_for_owner(&main_reservation, &request, Some("resp_main"), Some(1), &[]);
        abort_continuation_for_owner(&ContinuationReservation::new(
            ContinuationCandidate {
                turn_id: agent_reservation.turn_id(),
                previous_response_id: None,
                input_delta: None,
                input_delta_count: 0,
                disabled_reason: None,
            },
            Some(main.clone()),
            None,
        ));

        assert!(has_continuation_for_owner_for_tests(&main));
        assert!(has_continuation_for_owner_for_tests(&agent));
        let next = request_with_input(vec![input("one"), input("two")], None);
        assert_eq!(
            continuation_candidate_for_owner(Some(&agent), &next, true)
                .candidate()
                .previous_response_id
                .as_deref(),
            Some("resp_agent")
        );
    }

    #[test]
    fn missing_response_id_aborts_only_the_current_owner() {
        let _registry_guard = lock_registry();
        let owner = main_owner("session-a");
        let sibling = agent_owner("session-a", "agent-a");
        let request = request_with_input(vec![input("one")], None);
        start_and_record(&owner, &request, "resp_main");
        start_and_record(&sibling, &request, "resp_agent");

        let reservation = continuation_candidate_for_owner(Some(&owner), &request, true);
        record_continuation_for_owner(&reservation, &request, None, Some(1), &[]);

        assert!(!has_continuation_for_owner_for_tests(&owner));
        assert!(has_continuation_for_owner_for_tests(&sibling));
    }

    #[test]
    fn missing_socket_id_does_not_publish_reusable_state() {
        let _registry_guard = lock_registry();
        let owner = main_owner("session-no-socket");
        let request = request_with_input(vec![input("one")], None);
        let reservation = continuation_candidate_for_owner(Some(&owner), &request, true);

        record_continuation_for_owner(
            &reservation,
            &request,
            Some("resp_without_socket"),
            None,
            &[],
        );

        assert!(!has_continuation_for_owner_for_tests(&owner));
        let next = continuation_candidate_for_owner(Some(&owner), &request, true);
        assert_eq!(next.candidate().previous_response_id, None);
        assert_eq!(next.origin_socket_id(), None);
    }

    #[test]
    #[allow(deprecated)]
    fn legacy_recording_without_provenance_publishes_no_reusable_state() {
        let _registry_guard = lock_registry();
        let session_id = "legacy-no-provenance";
        let request = request_with_input(vec![input("one")], None);
        let candidate = continuation_candidate(Some(session_id), &request, true);

        record_continuation(
            Some(session_id),
            candidate.turn_id,
            &request,
            Some("resp_legacy"),
            &[],
        );

        assert!(!has_continuation_for_tests(session_id));
        let next = continuation_candidate(Some(session_id), &request, true);
        assert_eq!(next.previous_response_id, None);
    }

    #[test]
    fn same_owner_stale_turn_cannot_publish_clear_or_run_actions() {
        let _registry_guard = lock_registry();
        let owner = main_owner("session-a");
        let request = request_with_input(vec![input("one")], None);
        start_and_record(&owner, &request, "resp_1");

        let stale = continuation_candidate_for_owner(Some(&owner), &request, true);
        let current = continuation_candidate_for_owner(Some(&owner), &request, true);
        assert_eq!(
            current.candidate().disabled_reason.as_deref(),
            Some("superseded_turn")
        );
        record_continuation_for_owner(&stale, &request, Some("resp_stale"), Some(1), &[]);
        assert!(!has_continuation_for_owner_for_tests(&owner));
        record_continuation_for_owner(&current, &request, Some("resp_current"), Some(1), &[]);
        assert!(has_continuation_for_owner_for_tests(&owner));
        abort_continuation_for_owner(&stale);
        assert!(has_continuation_for_owner_for_tests(&owner));

        let mut ran = false;
        assert_eq!(if_current_turn_for_owner(&stale, || ran = true), None);
        assert!(!ran);
    }

    #[test]
    #[allow(deprecated)]
    fn missing_owner_or_turn_mutations_are_hard_noops() {
        let _registry_guard = lock_registry();
        let owner = main_owner("session-a");
        let request = request_with_input(vec![input("one")], None);
        start_and_record(&owner, &request, "resp_1");

        let missing_owner = ContinuationReservation::new(
            ContinuationCandidate {
                turn_id: Some(1),
                previous_response_id: None,
                input_delta: None,
                input_delta_count: 1,
                disabled_reason: None,
            },
            None,
            None,
        );
        let missing_turn = ContinuationReservation::new(
            ContinuationCandidate {
                turn_id: None,
                previous_response_id: None,
                input_delta: None,
                input_delta_count: 1,
                disabled_reason: None,
            },
            Some(owner.clone()),
            None,
        );
        record_continuation_for_owner(&missing_owner, &request, Some("ignored"), Some(1), &[]);
        record_continuation_for_owner(&missing_turn, &request, Some("ignored"), Some(1), &[]);
        abort_continuation_for_owner(&missing_owner);
        abort_continuation_for_owner(&missing_turn);
        clear_continuation_for_owner(None);
        assert!(has_continuation_for_owner_for_tests(&owner));

        let mut runs = 0;
        assert_eq!(
            if_current_turn_for_owner(&missing_owner, || runs += 1),
            None
        );
        assert_eq!(if_current_turn_for_owner(&missing_turn, || runs += 1), None);
        assert!(!with_current_turn_for_owner(&missing_owner, || runs += 1));
        assert!(!with_current_turn_for_owner(&missing_turn, || runs += 1));
        assert_eq!(if_current_turn(None, Some(1), || runs += 1), None);
        assert!(!with_current_turn(None, Some(1), || runs += 1));
        assert_eq!(runs, 0);
    }

    #[test]
    fn session_service_tier_changes_use_existing_prompt_compatibility_guard() {
        let _registry_guard = lock_registry();
        for enabled in [false, true] {
            let owner = main_owner(if enabled {
                "speed-enabled"
            } else {
                "speed-disabled"
            });
            let initial =
                request_with_input(vec![input("one")], Some(json!({"service_tier":"fast"})));
            start_and_record(&owner, &initial, "resp_fast");
            let same = request_with_input(
                vec![input("one"), input("two")],
                Some(json!({"service_tier":"fast"})),
            );
            let reservation = continuation_candidate_for_owner(Some(&owner), &same, enabled);
            assert_eq!(
                reservation.candidate().previous_response_id.as_deref(),
                enabled.then_some("resp_fast")
            );
            if enabled {
                assert_eq!(reservation.candidate().input_delta_count, 1);
                record_continuation_for_owner(&reservation, &same, Some("resp_same"), Some(1), &[]);
            }
            let changed = request_with_input(
                vec![input("one"), input("two"), input("three")],
                Some(json!({"service_tier":"ultrafast"})),
            );
            let reservation = continuation_candidate_for_owner(Some(&owner), &changed, enabled);
            assert!(reservation.candidate().previous_response_id.is_none());
            assert!(reservation.candidate().input_delta.is_none());
            if enabled {
                assert_eq!(
                    reservation.candidate().disabled_reason.as_deref(),
                    Some("prompt_changed")
                );
            }
        }
    }

    #[test]
    fn append_only_and_prompt_guards_stay_owner_scoped() {
        let _registry_guard = lock_registry();
        let owner = main_owner("session-a");
        let request = request_with_input(vec![input("one")], None);
        start_and_record(&owner, &request, "resp_1");

        let appended = request_with_input(vec![input("one"), input("two")], None);
        let reservation = continuation_candidate_for_owner(Some(&owner), &appended, true);
        assert_eq!(
            reservation.candidate().previous_response_id.as_deref(),
            Some("resp_1")
        );
        assert_eq!(reservation.candidate().input_delta_count, 1);

        let full_context = reservation.full_context_retry();
        assert_eq!(full_context.owner(), Some(&owner));
        assert_eq!(full_context.turn_id(), reservation.turn_id());
        assert_eq!(full_context.candidate().previous_response_id, None);
        assert!(full_context.candidate().input_delta.is_none());
        assert_eq!(full_context.origin_socket_id(), None);

        record_continuation_for_owner(&reservation, &appended, Some("resp_2"), Some(1), &[]);
        let changed = request_with_input(
            vec![input("one"), input("two"), input("three")],
            Some(json!({"service_tier": "flex"})),
        );
        let reservation = continuation_candidate_for_owner(Some(&owner), &changed, true);
        assert_eq!(
            reservation.candidate().disabled_reason.as_deref(),
            Some("prompt_changed")
        );
        assert!(!has_continuation_for_owner_for_tests(&owner));
    }

    #[test]
    fn lane_changes_reset_continuation_without_affecting_sibling_agents() {
        let _registry_guard = lock_registry();
        for original_lite in [false, true] {
            let owner = main_owner("lane-session");
            let sibling = agent_owner("lane-session", "agent");
            let lane_fields = |lite| {
                if lite {
                    json!({"parallel_tool_calls": false, "client_metadata": {
                        "ws_request_header_x_openai_internal_codex_responses_lite": "true"
                    }})
                } else {
                    json!({"parallel_tool_calls": true})
                }
            };
            let request = request_with_input(vec![input("one")], Some(lane_fields(original_lite)));
            start_and_record(&owner, &request, "resp_main");
            start_and_record(&sibling, &request, "resp_agent");
            let changed = request_with_input(
                vec![input("one"), input("two")],
                Some(lane_fields(!original_lite)),
            );
            let reservation = continuation_candidate_for_owner(Some(&owner), &changed, true);
            assert_eq!(
                reservation.candidate().disabled_reason.as_deref(),
                Some("prompt_changed")
            );
            assert_eq!(reservation.candidate().previous_response_id, None);
            assert_eq!(reservation.origin_socket_id(), None);
            assert!(!has_continuation_for_owner_for_tests(&owner));
            assert!(has_continuation_for_owner_for_tests(&sibling));
        }
    }

    fn function_call(call_id: &str, name: &str, arguments: &str) -> ResponsesInputItem {
        ResponsesInputItem::FunctionCall {
            call_id: call_id.to_string(),
            name: name.to_string(),
            arguments: arguments.to_string(),
        }
    }

    fn function_call_output(call_id: &str, output: &str) -> ResponsesInputItem {
        ResponsesInputItem::FunctionCallOutput {
            call_id: call_id.to_string(),
            output: ResponsesFunctionCallOutput::Text(output.to_string()),
        }
    }

    fn record_with_output_items(
        owner: &ContinuationOwner,
        request: &ResponsesRequest,
        response_id: &str,
        output_items: &[ResponsesInputItem],
    ) {
        let reservation = continuation_candidate_for_owner(Some(owner), request, true);
        record_continuation_for_owner(
            &reservation,
            request,
            Some(response_id),
            Some(1),
            output_items,
        );
    }

    #[test]
    fn function_call_arguments_with_reordered_keys_keep_continuation() {
        let _registry_guard = lock_registry();
        let owner = main_owner("session-a");
        let request = request_with_input(vec![input("one")], None);
        let recorded = function_call(
            "call_1",
            "Edit",
            "{\"file_path\":\"/tmp/x\",\"old_string\":\"a\",\"new_string\":\"b\"}",
        );
        record_with_output_items(&owner, &request, "resp_1", &[recorded]);

        let next = request_with_input(
            vec![
                input("one"),
                function_call(
                    "call_1",
                    "Edit",
                    "{\"file_path\":\"/tmp/x\",\"new_string\":\"b\",\"old_string\":\"a\"}",
                ),
                function_call_output("call_1", "done"),
            ],
            None,
        );
        let reservation = continuation_candidate_for_owner(Some(&owner), &next, true);
        assert_eq!(reservation.candidate().disabled_reason, None);
        assert_eq!(
            reservation.candidate().previous_response_id.as_deref(),
            Some("resp_1")
        );
        assert_eq!(reservation.candidate().input_delta_count, 1);
        let delta = reservation.candidate().input_delta.clone().unwrap();
        assert_eq!(delta.len(), 1);
        assert!(matches!(
            delta[0],
            ResponsesInputItem::FunctionCallOutput { .. }
        ));
    }

    #[test]
    fn function_call_arguments_with_different_values_are_not_append_only() {
        let _registry_guard = lock_registry();
        let owner = main_owner("session-a");
        let request = request_with_input(vec![input("one")], None);
        let recorded = function_call(
            "call_1",
            "Edit",
            "{\"file_path\":\"/tmp/x\",\"old_string\":\"a\",\"new_string\":\"b\"}",
        );
        record_with_output_items(&owner, &request, "resp_1", &[recorded]);

        let next = request_with_input(
            vec![
                input("one"),
                function_call(
                    "call_1",
                    "Edit",
                    "{\"file_path\":\"/tmp/x\",\"new_string\":\"c\",\"old_string\":\"a\"}",
                ),
                function_call_output("call_1", "done"),
            ],
            None,
        );
        let reservation = continuation_candidate_for_owner(Some(&owner), &next, true);
        assert_eq!(
            reservation.candidate().disabled_reason.as_deref(),
            Some("not_append_only")
        );
        assert_eq!(reservation.candidate().previous_response_id, None);
    }

    #[test]
    fn unparseable_function_call_arguments_require_exact_text() {
        let _registry_guard = lock_registry();
        let owner = main_owner("session-a");
        let request = request_with_input(vec![input("one")], None);
        record_with_output_items(
            &owner,
            &request,
            "resp_1",
            &[function_call("call_1", "Edit", "{not json")],
        );

        let identical = request_with_input(
            vec![
                input("one"),
                function_call("call_1", "Edit", "{not json"),
                function_call_output("call_1", "done"),
            ],
            None,
        );
        let reservation = continuation_candidate_for_owner(Some(&owner), &identical, true);
        assert_eq!(reservation.candidate().disabled_reason, None);
        assert_eq!(
            reservation.candidate().previous_response_id.as_deref(),
            Some("resp_1")
        );
        assert_eq!(reservation.candidate().input_delta_count, 1);

        record_with_output_items(
            &owner,
            &request,
            "resp_2",
            &[function_call("call_1", "Edit", "{not json")],
        );
        let spaced = request_with_input(
            vec![
                input("one"),
                function_call("call_1", "Edit", "{not json "),
                function_call_output("call_1", "done"),
            ],
            None,
        );
        let reservation = continuation_candidate_for_owner(Some(&owner), &spaced, true);
        assert_eq!(
            reservation.candidate().disabled_reason.as_deref(),
            Some("not_append_only")
        );
        assert_eq!(reservation.candidate().previous_response_id, None);
    }

    #[test]
    fn input_items_equivalent_compares_arguments_as_json() {
        assert!(input_items_equivalent(
            &function_call("call_1", "Edit", "{\"a\": 1}"),
            &function_call("call_1", "Edit", "{\"a\":1}"),
        ));
        assert!(!input_items_equivalent(
            &function_call("call_1", "Edit", "{\"a\":1}"),
            &function_call("call_1", "Edit", "{not json"),
        ));
        assert!(!input_items_equivalent(
            &function_call("call_1", "Edit", "{\"a\":1}"),
            &function_call("call_2", "Edit", "{\"a\":1}"),
        ));
        assert!(!input_items_equivalent(
            &function_call("call_1", "Edit", "{\"a\":1}"),
            &function_call("call_1", "Write", "{\"a\":1}"),
        ));
        assert!(input_items_equivalent(&input("one"), &input("one")));
        assert!(!input_items_equivalent(&input("one"), &input("two")));
        assert!(!input_items_equivalent(
            &input("one"),
            &function_call("call_1", "Edit", "{\"a\":1}"),
        ));
    }
}
