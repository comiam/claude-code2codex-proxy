#![allow(deprecated)]

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use claude_code_proxy::config::is_verbose;
use claude_code_proxy::provider::RequestContext;
use claude_code_proxy::providers::codex::auth::token_store::StoredAuth;
use claude_code_proxy::providers::codex::client::{
    ActualTransport, CodexError, CodexErrorOrigin, CodexHttpClient, CodexResponse,
    build_codex_search_headers,
};
use claude_code_proxy::providers::codex::continuation::{
    ContinuationCandidate, abort_continuation, clear_continuation, continuation_candidate,
    has_continuation_for_tests, if_current_turn, is_current_turn, record_continuation,
    with_current_turn,
};
use claude_code_proxy::providers::codex::search::{
    SearchRequest, SearchResponse, build_search_request,
};
use claude_code_proxy::providers::codex::translate::request::ResponsesRequest;
use claude_code_proxy::providers::codex::websocket::{
    CodexWebSocketEventReceiver, invalidate_codex_websocket_pool_key,
    invalidate_codex_websocket_pool_owner, invalidate_codex_websocket_pool_turn,
};
use claude_code_proxy::providers::translate_shared::{ContentBlock, normalize_content};
use claude_code_proxy::{MessagesRequest, request_identity::ConversationIdentity};
use serde_json::{Value, json};

fn baseline_continuation_forms(session_id: Option<&str>, body: &ResponsesRequest) {
    let candidate = continuation_candidate(session_id, body, true);
    record_continuation(
        session_id,
        candidate.turn_id,
        body,
        candidate.previous_response_id.as_deref(),
        &[],
    );
    abort_continuation(session_id, candidate.turn_id);
    let _: Option<usize> = if_current_turn(session_id, candidate.turn_id, || 1);
    let _: bool = with_current_turn(session_id, candidate.turn_id, || {});
    let _: bool = is_current_turn(session_id, candidate.turn_id);
    clear_continuation(session_id);
    let _: bool = has_continuation_for_tests("compat-session");
}

fn baseline_pool_invalidation_forms() {
    invalidate_codex_websocket_pool_key("compat-session");
    invalidate_codex_websocket_pool_turn("compat-session", Some(1));
}

async fn baseline_client_forms(
    client: &Arc<CodexHttpClient>,
    body: &ResponsesRequest,
    ctx: &RequestContext,
    candidate: &ContinuationCandidate,
) {
    let _: Result<CodexResponse, CodexError> = client.post_codex(body, ctx, Some(candidate)).await;
    let _ = client
        .stream_codex_websocket_events(body, ctx, Some(candidate))
        .await;
}

#[test]
fn baseline_codex_public_api_forms_compile() {
    let _error = CodexError {
        status: 422,
        message: "synthetic failure".to_string(),
        detail: None,
        retry_after: None,
        usage_limit: None,
        origin: CodexErrorOrigin::Http,
    };
    let _context = RequestContext {
        req_id: "compat-request".to_string(),
        session_id: None,
        session_seq: None,
        provider: "codex".to_string(),
        traffic: None,
        monitor: None,
    };

    let (_tx, receiver) = tokio::sync::mpsc::channel::<Result<serde_json::Value, CodexError>>(1);
    let mut receiver: CodexWebSocketEventReceiver = receiver;

    let _ = receiver.try_recv();
    receiver.close();
    let _: usize = receiver.len();
    let waker = futures_util::task::noop_waker();
    let mut context = Context::from_waker(&waker);
    let _: Poll<Option<Result<serde_json::Value, CodexError>>> =
        Pin::new(&mut receiver).poll_recv(&mut context);

    let response = CodexResponse {
        body: vec![1, 2, 3],
        status: 200,
        headers: vec![("content-type".to_string(), "text/event-stream".to_string())],
        transport: ActualTransport::WebSocket,
    };
    assert_eq!(response.body, vec![1, 2, 3]);
    assert_eq!(response.status, 200);
    assert_eq!(
        response.headers,
        vec![("content-type".to_string(), "text/event-stream".to_string())]
    );
    assert_eq!(response.transport, ActualTransport::WebSocket);

    let _candidate = ContinuationCandidate {
        turn_id: Some(1),
        previous_response_id: Some("resp_compat".to_string()),
        input_delta: None,
        input_delta_count: 0,
        disabled_reason: None,
    };

    let _: fn(Option<&str>, &ResponsesRequest) = baseline_continuation_forms;
    let _: fn() = baseline_pool_invalidation_forms;
    let _ = baseline_client_forms;
}

fn header_identity_kind(identity: ConversationIdentity) -> &'static str {
    match identity {
        ConversationIdentity::Main(_) => "main",
        ConversationIdentity::Agent(_, _) => "agent",
    }
}

async fn baseline_search_client_form(
    client: &CodexHttpClient,
    request: &SearchRequest,
    ctx: &RequestContext,
) -> Result<SearchResponse, CodexError> {
    client.post_search(request, ctx).await
}

#[test]
fn baseline_standalone_search_and_header_identity_forms_compile() {
    let _: fn(&StoredAuth, &RequestContext) -> Result<http::HeaderMap, CodexError> =
        build_codex_search_headers;
    type BuildSearchRequest =
        fn(&MessagesRequest, &str, Option<&str>) -> Result<(SearchRequest, String), anyhow::Error>;
    let _: BuildSearchRequest = build_search_request;
    let _: fn(&ConversationIdentity) = invalidate_codex_websocket_pool_owner;
    let _ = baseline_search_client_form;
    assert_eq!(
        header_identity_kind(ConversationIdentity::Main("s".into())),
        "main"
    );
    assert_eq!(
        header_identity_kind(ConversationIdentity::Agent("s".into(), "a".into())),
        "agent"
    );
}

#[test]
fn baseline_independent_verbose_and_content_forms_work() {
    let _: fn() -> bool = is_verbose;
    let normalize: fn(&Value, Value) -> Vec<ContentBlock> = normalize_content;
    let supplied_default = json!({"fallback":"synthetic"});
    let blocks = normalize(
        &json!([
            {"type":"tool_use","id":"missing-first","name":"lookup"},
            {"type":"tool_use","id":"explicit-null","name":"lookup","input":null},
            {"type":"tool_use","id":"explicit-input","name":"lookup","input":{"query":"hello"}},
            {"type":"tool_use","id":"missing-last","name":"lookup"}
        ]),
        supplied_default.clone(),
    );
    let inputs: Vec<_> = blocks
        .into_iter()
        .map(|block| match block {
            ContentBlock::ToolUse { input, .. } => input,
            unexpected => panic!("expected a tool-use block, found {unexpected:?}"),
        })
        .collect();
    assert_eq!(
        inputs,
        [
            supplied_default.clone(),
            Value::Null,
            json!({"query":"hello"}),
            supplied_default
        ]
    );
}
