//! Full protocol matrix in isolated test servers, plus a real shipping-CLI smoke test.
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::{Router, routing::post};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

#[derive(Default)]
struct Script {
    attempts: usize,
    fail: bool,
    contradictory_status: bool,
    statusless_at: Option<usize>,
    interrupted_middle: bool,
    recover_after: usize,
    thinking_only: bool,
    compatibility_skip: bool,
}

fn next_events(script: &Mutex<Script>) -> Vec<Value> {
    let mut script = script.lock().unwrap();
    script.attempts += 1;
    if script.fail {
        return vec![
            json!({"type":"response.failed","response":{"status":"failed","error":{
                "code":"invalid_prompt","message":"scripted rejection"
            }}}),
        ];
    }
    if script.interrupted_middle && script.attempts == 2 {
        return vec![json!({"type":"response.incomplete","response":{
            "status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}
        }})];
    }
    let mut events = vec![];
    if script.compatibility_skip {
        events.push(json!({"type":"response.compaction.compacting"}));
    } else if script.thinking_only {
        events.extend([
            json!({"type":"response.created","response":{"id":"resp_thinking"}}),
            json!({"type":"response.reasoning_summary_text.delta","output_index":0,"delta":"considering"}),
            json!({"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","summary":[]}}),
        ]);
    } else if script.attempts >= script.recover_after {
        events.push(json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_recovered"}}));
        events.push(json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"recovered"}));
        events.push(json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"msg_recovered"}}));
    }
    let mut terminal = json!({"type":"response.completed","response":{
        "id":format!("resp_{}", script.attempts),"status":if script.contradictory_status && script.attempts < 3 { "in_progress" } else { "completed" },"output":[],
        "usage":{"input_tokens":1,"output_tokens":0}
    }});
    if script.statusless_at == Some(script.attempts) {
        terminal["response"]
            .as_object_mut()
            .unwrap()
            .remove("status");
    }
    events.push(terminal);
    events
}

const CHILD_READY_FILE: &str = "CCP_TEST_EMPTY_COMPLETION_READY_FILE";
const CASES: &[&str] = &[
    "success",
    "whitespace",
    "telemetry_inline",
    "telemetry_tail",
    "telemetry_with_instruction",
    "text",
    "hook",
    "system",
    "partial",
    "unmatched",
    "error",
    "failed",
    "non_completed",
    "statusless_first",
    "statusless_middle",
    "interrupted_middle",
];

struct Child {
    process: std::process::Child,
    stderr: PathBuf,
}

impl Child {
    fn diagnostics(&self) -> String {
        std::fs::read_to_string(&self.stderr).unwrap_or_default()
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[derive(Clone, Copy)]
enum ProxyProcess {
    FastTestServer,
    ShippingCli,
}

// Invoked by this binary's parent fixture, never by the shipping CLI. Returning
// immediately without the marker keeps the ordinary test invocation harmless.
#[test]
fn fast_proxy_process() {
    let Some(ready_file) = std::env::var_os(CHILD_READY_FILE) else {
        return;
    };
    claude_code_proxy::retry::set_zero_retry_delay_for_tests(true);
    claude_code_proxy::providers::codex::websocket::set_zero_websocket_connect_delay_for_tests(
        true,
    );
    let _diagnostics = claude_code_proxy::logging::start_diagnostics();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        std::fs::write(ready_file, listener.local_addr().unwrap().to_string()).unwrap();
        claude_code_proxy::server::serve_listener(
            listener,
            Some(claude_code_proxy::monitor::MonitorHandle::default()),
            std::future::pending::<()>(),
        )
        .await
        .unwrap();
    });
}

async fn start_proxy(
    kind: ProxyProcess,
    directory: &Path,
    upstream: std::net::SocketAddr,
    transport: &str,
) -> (Child, reqwest::Client, String) {
    let ready_file = directory.join("proxy-address");
    let stderr = directory.join("proxy-stderr.log");
    let mut base = None;
    let mut command = match kind {
        ProxyProcess::FastTestServer => {
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .env_clear()
                .args(["--exact", "fast_proxy_process", "--nocapture"]);
            command.env(CHILD_READY_FILE, &ready_file);
            command
        }
        ProxyProcess::ShippingCli => {
            let port = std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port();
            base = Some(format!("http://127.0.0.1:{port}"));
            let mut command = Command::new(env!("CARGO_BIN_EXE_claude-code-proxy"));
            command
                .env_clear()
                .args(["serve", "--port", &port.to_string(), "--no-monitor"]);
            command
        }
    };
    command
        .env("HOME", directory)
        .env("USERPROFILE", directory)
        .env("XDG_CONFIG_HOME", directory.join("xdg-config"))
        .env("CCP_CONFIG_DIR", directory)
        .env("XDG_STATE_HOME", directory.join("state"))
        .env(
            "CCP_CODEX_TRANSPORT",
            if transport == "auto-http" {
                "auto"
            } else {
                transport
            },
        )
        .env("CCP_CODEX_BASE_URL", format!("http://{upstream}"))
        .env("CCP_CODEX_PREVIOUS_RESPONSE_ID", "0")
        .env("CCP_CODEX_SERVER_COMPACTION", "0")
        .env("NO_PROXY", "127.0.0.1,localhost")
        .stdout(Stdio::null())
        .stderr(Stdio::from(std::fs::File::create(&stderr).unwrap()));
    let mut child = Child {
        process: command.spawn().unwrap(),
        stderr,
    };
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = child.process.try_wait().unwrap() {
            panic!(
                "proxy exited before readiness: {status}\n{}",
                child.diagnostics()
            );
        }
        if base.is_none()
            && let Ok(address) = std::fs::read_to_string(&ready_file)
            && let Ok(address) = address.trim().parse::<std::net::SocketAddr>()
        {
            assert!(address.ip().is_loopback());
            base = Some(format!("http://{address}"));
        }
        if let Some(base) = base.as_ref()
            && client
                .get(format!("{base}/healthz"))
                .timeout(Duration::from_millis(200))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
        {
            return (child, client, base.clone());
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "proxy did not start\n{}",
            child.diagnostics()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn run_cases(
    transports: &[&'static str],
    cases: &[&str],
    kind: ProxyProcess,
) -> (usize, usize) {
    let mut requests = 0;
    let mut total_attempts = 0;
    for &transport in transports {
        let script = Arc::new(Mutex::new(Script::default()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = listener.local_addr().unwrap();
        let state = script.clone();
        let upstream_task = tokio::spawn(async move {
            if matches!(transport, "http" | "auto-http") {
                let app = Router::new().fallback(post(move || {
                    let state = state.clone();
                    async move {
                        let body = next_events(&state)
                            .into_iter()
                            .map(|event| format!("data: {event}\n\n"))
                            .collect::<String>();
                        ([("content-type", "text/event-stream")], body)
                    }
                }));
                axum::serve(listener, app).await.unwrap();
            } else {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    let state = state.clone();
                    tokio::spawn(async move {
                        let mut socket = accept_async(stream).await.unwrap();
                        while let Some(Ok(message)) = socket.next().await {
                            match message {
                                Message::Text(_) => {
                                    for event in next_events(&state) {
                                        if socket
                                            .send(Message::Text(event.to_string()))
                                            .await
                                            .is_err()
                                        {
                                            return;
                                        }
                                    }
                                }
                                Message::Ping(payload) => {
                                    let _ = socket.send(Message::Pong(payload)).await;
                                }
                                Message::Close(_) => return,
                                _ => {}
                            }
                        }
                    });
                }
            }
        });
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("codex")).unwrap();
        std::fs::write(
            dir.path().join("codex/auth.json"),
            json!({
                "access":"synthetic-access","refresh":"synthetic-refresh",
                "expires":4_102_444_800_000_i64,"account_id":"synthetic-account"
            })
            .to_string(),
        )
        .unwrap();
        let (_proxy, client, base) = start_proxy(kind, dir.path(), upstream, transport).await;
        for stream in [false, true] {
            for &case in cases {
                if (case == "compact_skip_json" && stream)
                    || (case == "compact_skip_sse" && !stream)
                {
                    continue;
                }
                *script.lock().unwrap() = Script {
                    attempts: 0,
                    fail: case == "failed",
                    contradictory_status: case == "non_completed",
                    statusless_at: match case {
                        "statusless_first" => Some(1),
                        "statusless_middle" => Some(2),
                        _ => None,
                    },
                    interrupted_middle: case == "interrupted_middle",
                    recover_after: match case {
                        "compact_empty" | "compact_telemetry" => usize::MAX,
                        "compact_summary" => 1,
                        "statusless_middle" | "interrupted_middle" => 4,
                        _ => 3,
                    },
                    thinking_only: case == "thinking_delta_only",
                    compatibility_skip: matches!(
                        case,
                        "compact_skip_json" | "compact_skip_sse" | "ordinary_skip"
                    ),
                };
                let mut results =
                    vec![json!({"type":"tool_result","tool_use_id":"a","content":"sent"})];
                let telemetry =
                    "<system-reminder>Token usage: 150/200; 50 remaining</system-reminder>";
                match case {
                    "telemetry_inline" => results.push(json!({"type":"text","text":telemetry})),
                    "whitespace" => results.push(json!({"type":"text","text":" \n\t"})),
                    "text" => results.push(json!({"type":"text","text":"please continue"})),
                    "hook" => results.push(json!({"type":"text","text":"<system-reminder>PostToolUse hook: continue</system-reminder>"})),
                    "unmatched" => results[0]["tool_use_id"] = json!("unknown"),
                    "error" => results[0]["is_error"] = json!(true),
                    _ => {}
                }
                let mut calls = vec![json!({"type":"tool_use","id":"a","name":"reply","input":{}})];
                if case == "partial" {
                    calls.push(json!({"type":"tool_use","id":"b","name":"reply","input":{}}));
                }
                let mut messages = vec![
                    json!({"role":"user","content":"ping"}),
                    json!({"role":"assistant","content":calls}),
                    json!({"role":"user","content":results}),
                ];
                if matches!(
                    case,
                    "telemetry_tail" | "telemetry_with_instruction" | "compact_telemetry"
                ) {
                    let text = if case == "telemetry_with_instruction" {
                        format!("{telemetry}\nPlease continue.")
                    } else {
                        telemetry.to_owned()
                    };
                    messages.push(json!({"role":"user","content":text}));
                }
                if case == "system" {
                    messages.push(json!({"role":"system","content":"PostToolUse hook: continue"}));
                }
                let mut request = json!({
                    "model":"gpt-5.6-sol","max_tokens":64,"stream":stream,"messages":messages,
                    "tools":[{"name":"reply","input_schema":{"type":"object","properties":{}}}]
                });
                if case.starts_with("compact_") {
                    request["system"] = json!(
                        "You are a helpful AI assistant tasked with summarizing conversations."
                    );
                }
                let response = client
                    .post(format!("{base}/v1/messages"))
                    .json(&request)
                    .send()
                    .await
                    .unwrap_or_else(|error| {
                        panic!("{transport} stream={stream} case={case}: {error}")
                    });
                let status = response.status();
                let body = response.text().await.unwrap();
                let attempts = script.lock().unwrap().attempts;
                requests += 1;
                total_attempts += attempts;
                let context = format!(
                    "{transport} stream={stream} case={case}: {status} attempts={attempts} body={body}"
                );
                if case == "failed" {
                    assert!(!status.is_success(), "{context}");
                    assert_eq!(attempts, 1, "{context}");
                } else if case.starts_with("compact_") && case != "compact_summary" {
                    assert!(attempts > 2, "{context}");
                    assert!(
                        !body.contains("end_turn") && !body.contains("message_stop"),
                        "{context}"
                    );
                    if stream {
                        // The proxy has already opened the SSE body with a ping.
                        assert!(status.is_success(), "{context}");
                        assert_eq!(body.matches("event: ping").count(), 1, "{context}");
                        assert_eq!(body.matches("event: error").count(), 1, "{context}");
                    } else {
                        assert_eq!(
                            status,
                            reqwest::StatusCode::SERVICE_UNAVAILABLE,
                            "{context}"
                        );
                        assert_eq!(
                            serde_json::from_str::<Value>(&body).unwrap()["type"],
                            "error",
                            "{context}"
                        );
                    }
                } else if case == "thinking_delta_only" {
                    assert_eq!(attempts, 1, "{context}");
                    if stream {
                        assert!(status.is_success(), "{context}");
                        assert!(body.contains("considering"), "{context}");
                        assert_eq!(body.matches("event: error").count(), 1, "{context}");
                        assert_eq!(body.matches("event: ping").count(), 1, "{context}");
                        assert!(
                            !body.contains("end_turn") && !body.contains("message_stop"),
                            "{context}"
                        );
                    } else {
                        assert_eq!(status, reqwest::StatusCode::BAD_GATEWAY, "{context}");
                        let error: Value = serde_json::from_str(&body).unwrap();
                        assert_eq!(error["type"], "error", "{context}");
                        assert!(error.get("stop_reason").is_none(), "{context}");
                    }
                } else {
                    assert!(status.is_success(), "{context}");
                    let eligible = matches!(
                        case,
                        "success"
                            | "whitespace"
                            | "telemetry_inline"
                            | "telemetry_tail"
                            | "ordinary_skip"
                    );
                    let expected_attempts = match case {
                        "compact_summary" | "ordinary_skip" => 1,
                        _ if eligible => 2,
                        "statusless_middle" | "interrupted_middle" => 4,
                        _ => 3,
                    };
                    assert_eq!(attempts, expected_attempts, "{context}");
                    assert_eq!(body.contains("recovered"), !eligible, "{context}");
                    if stream {
                        assert!(body.contains("event: message_stop"), "{context}");
                        assert!(body.contains("\"stop_reason\":\"end_turn\""), "{context}");
                    } else {
                        let message: Value = serde_json::from_str(&body).unwrap();
                        assert_eq!(message["stop_reason"], "end_turn", "{context}");
                        if eligible {
                            assert_eq!(message["content"], json!([]), "{context}");
                        }
                    }
                }
            }
        }
        upstream_task.abort();
    }
    (requests, total_attempts)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_process_empty_tool_completion_preserves_negative_cases() {
    let totals = run_cases(
        &["http", "websocket", "auto", "auto-http"],
        CASES,
        ProxyProcess::FastTestServer,
    )
    .await;
    assert_eq!(
        totals,
        (128, 352),
        "the full transport/case matrix must stay covered"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_requires_a_summary_even_after_a_resolved_tool_turn() {
    let (requests, _) = run_cases(
        &["http", "websocket"],
        &["compact_summary", "compact_empty", "compact_telemetry"],
        ProxyProcess::FastTestServer,
    )
    .await;
    assert_eq!(requests, 12);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_skip_is_not_a_summary_json() {
    let (requests, _) = run_cases(
        &["http", "websocket"],
        &["compact_skip_json"],
        ProxyProcess::FastTestServer,
    )
    .await;
    assert_eq!(requests, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_skip_is_not_a_summary_sse() {
    let (requests, _) = run_cases(
        &["http", "websocket"],
        &["compact_skip_sse"],
        ProxyProcess::FastTestServer,
    )
    .await;
    assert_eq!(requests, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_skip_only_completion_still_succeeds() {
    let totals = run_cases(
        &["http", "websocket"],
        &["ordinary_skip"],
        ProxyProcess::FastTestServer,
    )
    .await;
    assert_eq!(totals, (4, 4));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reasoning_delta_alone_is_not_an_answer() {
    let totals = run_cases(
        &["http", "websocket"],
        &["thinking_delta_only"],
        ProxyProcess::FastTestServer,
    )
    .await;
    assert_eq!(totals, (4, 4));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shipping_cli_preserves_empty_tool_completion_retry() {
    let totals = run_cases(&["websocket"], &["success"], ProxyProcess::ShippingCli).await;
    assert_eq!(
        totals,
        (2, 4),
        "both streaming modes must retry through the real CLI"
    );
}
