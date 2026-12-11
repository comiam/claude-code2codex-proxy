use axum::{Json, Router, extract::State, http::HeaderMap, response::IntoResponse, routing::post};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};

struct Proxy(Child);

impl Drop for Proxy {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

type Captures = Arc<Mutex<Vec<(HeaderMap, Value)>>>;

async fn upstream(
    State(captures): State<Captures>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    captures.lock().unwrap().push((headers, body.clone()));
    let frames: String = fixture_events(&body)
        .iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect();
    ([("content-type", "text/event-stream")], frames)
}

fn fixture_events(body: &Value) -> Vec<Value> {
    let input = body["input"].to_string();
    let mut events = Vec::new();
    if body["model"] == "gpt-6-luna" {
        let verdict = if body["max_output_tokens"].is_null() {
            "<block>no</block> extra text"
        } else if input.contains("malformed fixture") {
            "I approve."
        } else if input.contains("confirmation fixture") {
            "ASK"
        } else if body["input"][1].to_string().contains("approved-argument") {
            "<block>no</block>"
        } else {
            "<block>yes</block><category>Test Rule</category><reason>[Test Rule] fixture</reason>"
        };
        events.push(json!({"type":"response.output_text.delta","output_index":0,"delta":verdict}));
        events.push(json!({"type":"response.output_item.done","output_index":0,
            "item":{"type":"message","id":"msg_review","content":[{"type":"output_text","text":verdict}]}}));
    } else if input.contains("text-only fixture")
        || input.contains("ccp cli fixture") && input.contains("function_call_output")
    {
        events.push(
            json!({"type":"response.output_text.delta","output_index":0,"delta":"Text only"}),
        );
        events.push(json!({"type":"response.output_item.done","output_index":0,
            "item":{"type":"message","id":"msg_text","content":[{"type":"output_text","text":"Text only"}]}}));
    } else {
        for (index, (id, value)) in [
            ("toolu_one", "approved-argument"),
            ("toolu_two", "blocked-argument"),
        ]
        .into_iter()
        .enumerate()
        {
            let args = json!({"value":value}).to_string();
            let name = if input.contains("ccp cli fixture") {
                "mcp__fixture__echo"
            } else {
                "fixture"
            };
            let item = json!({"type":"function_call","id":format!("fc_{index}"),"call_id":id,"name":name,"arguments":args});
            let mut start = item.clone();
            start["arguments"] = "".into();
            events.push(
                json!({"type":"response.output_item.added","output_index":index,"item":start}),
            );
            events.push(json!({"type":"response.function_call_arguments.delta","output_index":index,"delta":&args[..8]}));
            events.push(json!({"type":"response.function_call_arguments.delta","output_index":index,"delta":&args[8..]}));
            events
                .push(json!({"type":"response.output_item.done","output_index":index,"item":item}));
        }
    }
    events.push(json!({"type":"response.completed","response":{"status":"completed","id":"resp_fixture","usage":{"input_tokens":11,"output_tokens":4}}}));
    events
}

async fn messages(
    client: &reqwest::Client,
    local: &str,
    body: &Value,
    beta: bool,
    session: Option<&str>,
) -> String {
    let mut request = client.post(format!("{local}/v1/messages")).json(body);
    if beta {
        request = request.header("anthropic-beta", "dangerous-tool-use-2026-09-03");
    }
    if let Some(session) = session {
        request = request.header("x-claude-code-session-id", session);
    }
    request
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap()
}

fn brave_command(session: &str, args: &str) -> Value {
    json!({"model":"gpt-5.6-sol","max_tokens":64,"messages":[{"role":"user","content":[
        {"type":"text","text":format!("<command-message>brave</command-message>\n<command-name>/brave</command-name>\n<command-args>{args}</command-args>\n")},
        {"type":"text","text":format!("Base directory for this skill: /tmp/local/.claude/skills/brave\n\n<ccp-brave version=\"1\" session=\"{session}\"/>\n<ccp-brave-args>{args}</ccp-brave-args>\n")}
    ]}]})
}

fn verdicts(text: &str) -> Value {
    serde_json::from_str::<Value>(text).unwrap()["safeguard_results"][0]["status"]["tool_uses"]
        .clone()
}

fn count_reviews(captures: &Captures) -> usize {
    captures
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["max_output_tokens"] == 128)
        .count()
}

#[tokio::test]
async fn codex_tool_review_is_returned_for_each_wire_id() {
    review_lifecycle("http", false).await;
}

#[tokio::test]
async fn websocket_generation_uses_the_same_http_reviewer() {
    review_lifecycle("websocket", false).await;
}

#[tokio::test]
#[ignore = "requires installed Claude Code and Python 3; loopback only"]
async fn installed_cli_uses_proxy_safeguard_verdicts() {
    review_lifecycle("http", true).await;
}

async fn review_lifecycle(transport: &str, check_cli: bool) {
    let scratch = tempfile::tempdir().unwrap();
    std::fs::create_dir(scratch.path().join("codex")).unwrap();
    std::fs::write(scratch.path().join("codex/auth.json"),
        r#"{"access":"fixture-review-auth-token","refresh":"fixture","expires":4102444800000,"account_id":"fixture"}"#).unwrap();
    let captures: Captures = Default::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_address = listener.local_addr().unwrap();
    let fixture = Router::new()
        .route("/responses", post(upstream))
        .with_state(captures.clone());
    let upstream_task = tokio::spawn(async move { axum::serve(listener, fixture).await.unwrap() });
    let multiplexer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/responses", multiplexer.local_addr().unwrap());
    let multiplexer_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = multiplexer.accept().await {
            tokio::spawn(async move {
                let mut first = [0; 1];
                if !matches!(stream.peek(&mut first).await, Ok(1)) {
                    return;
                }
                if first[0] == b'G' {
                    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                    while let Some(Ok(tokio_tungstenite::tungstenite::Message::Text(request))) =
                        socket.next().await
                    {
                        let body: Value = serde_json::from_str(&request).unwrap();
                        assert_ne!(body["max_output_tokens"], 128, "reviews use HTTP only");
                        for item in fixture_events(&body) {
                            socket
                                .send(tokio_tungstenite::tungstenite::Message::Text(
                                    item.to_string(),
                                ))
                                .await
                                .unwrap();
                        }
                    }
                } else {
                    let mut http = tokio::net::TcpStream::connect(http_address).await.unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut stream, &mut http).await;
                }
            });
        }
    });

    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let mut command = Command::new(env!("CARGO_BIN_EXE_claude-code-proxy"));
    command
        .env_clear()
        .env("HOME", scratch.path())
        .env("XDG_CONFIG_HOME", scratch.path())
        .env("XDG_STATE_HOME", scratch.path())
        .env("CCP_CONFIG_DIR", scratch.path())
        .env("CCP_CODEX_BASE_URL", endpoint)
        .env("CCP_CODEX_TRANSPORT", transport)
        .env("CCP_CODEX_RESPONSES_API", "0")
        .env("CCP_TRAFFIC_LOG", "1")
        .args(["serve", "--no-monitor", "--port", &port.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _proxy = Proxy(command.spawn().unwrap());
    let local = format!("http://127.0.0.1:{port}");
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.get(format!("{local}/healthz")).send().await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    let request = json!({"model":"gpt-5.6-sol","max_tokens":1024,
        "tools":[{"name":"fixture","input_schema":{"type":"object"}}],
        "messages":[{"role":"user","content":[
            {"type":"text","text":"Call the inert tool."},
            {"type":"tool_result","tool_use_id":"previous_call","content":"UNTRUSTED_TOOL_RESULT"},
            {"type":"text","text":"<system-reminder>INJECTED_REMINDER</system-reminder>"}
        ]}],
        "safeguards":[{"type":"dangerous_tool_use","classifier_context":{"v":1,
            "auto_mode":{"hard_deny":["Fixture hard deny rule"]},"live_cwd":"/fixture/project"}}]});
    for stream in [false, true] {
        let mut body = request.clone();
        body["stream"] = stream.into();
        let response = client
            .post(format!("{local}/v1/messages"))
            .header("anthropic-beta", "dangerous-tool-use-2026-09-03")
            .header("x-claude-code-session-id", "review-test-session")
            .json(&body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let text = response.text().await.unwrap();
        let results = if stream {
            claude_code_proxy::anthropic::sse::parse_sse_events(text.as_bytes()).into_iter()
                .find(|event| event.event.as_deref() == Some("message_delta"))
                .map(|event| serde_json::from_str::<Value>(&event.data).unwrap()["delta"]["safeguard_results"].clone())
                .unwrap_or(Value::Null)
        } else {
            serde_json::from_str::<Value>(&text).unwrap()["safeguard_results"].clone()
        };
        assert_eq!(
            results[0]["status"]["tool_uses"]["toolu_one"]["outcome"], "not_flagged",
            "{text}"
        );
        assert_eq!(
            results[0]["status"]["tool_uses"]["toolu_two"]["outcome"], "flagged",
            "{text}"
        );
    }
    let first_captures = captures.lock().unwrap().clone();
    let reviews: Vec<_> = first_captures
        .iter()
        .filter(|(_, body)| body["model"] == "gpt-6-luna")
        .collect();
    assert_eq!(reviews.len(), 4);
    for (headers, body) in &reviews {
        assert_eq!(headers["session-id"], "review-test-session");
        assert_eq!(body["prompt_cache_key"], "review-test-session");
        assert_eq!(body["input"].as_array().unwrap().len(), 2);
        assert_eq!(body["input"][0], reviews[0].1["input"][0]);
        assert_eq!(body["input"][0]["role"], "developer");
        assert_eq!(body["reasoning"]["effort"], "low");
        assert_eq!(body["reasoning"]["context"], "all_turns");
        assert_eq!(body["max_output_tokens"], 128);
        assert_eq!(body["store"], false);
        assert!(body.get("previous_response_id").is_none());
        let context = body["input"][1]["content"][0]["text"].as_str().unwrap();
        assert!(context.contains("Call the inert tool."));
        assert!(context.contains("Fixture hard deny rule"));
        assert!(context.contains("/fixture/project"));
        assert!(!context.contains("UNTRUSTED_TOOL_RESULT"));
        assert!(!context.contains("INJECTED_REMINDER"));
    }
    let traffic_root = scratch.path().join("claude-code-proxy/traffic");
    tokio::time::timeout(Duration::from_secs(3), async {
        while !traffic_root.is_dir() || !assert_capture_has_no_review_secrets(&traffic_root) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    let session = "review-test-session";
    let on = messages(
        &client,
        &local,
        &brave_command(session, "fixture approval"),
        true,
        Some(session),
    )
    .await;
    assert!(on.contains("/brave is enabled"));
    let mut beta_only = request.clone();
    beta_only.as_object_mut().unwrap().remove("safeguards");
    for (body, beta) in [(&request, true), (&request, false), (&beta_only, true)] {
        let response = verdicts(&messages(&client, &local, body, beta, Some(session)).await);
        assert_eq!(response["toolu_one"]["outcome"], "not_flagged");
        assert_eq!(response["toolu_two"]["outcome"], "not_flagged");
    }
    assert_eq!(
        count_reviews(&captures),
        4,
        "brave must make no HTTP checks"
    );
    let other = verdicts(&messages(&client, &local, &request, false, Some("other-session")).await);
    assert_eq!(other["toolu_two"]["outcome"], "flagged");
    assert_eq!(count_reviews(&captures), 6);
    let no_identity = verdicts(&messages(&client, &local, &request, true, None).await);
    assert_eq!(no_identity["toolu_one"]["type"], "unavailable");
    assert_eq!(count_reviews(&captures), 6);
    let off = messages(
        &client,
        &local,
        &brave_command(session, "off"),
        true,
        Some(session),
    )
    .await;
    assert!(off.contains("/brave is disabled"));
    let after_off = verdicts(&messages(&client, &local, &beta_only, true, Some(session)).await);
    assert_eq!(after_off["toolu_two"]["outcome"], "flagged");
    assert_eq!(count_reviews(&captures), 8);

    let mut no_signals = beta_only.clone();
    no_signals["server_tool_review"] = "Brave".into();
    let ordinary = messages(&client, &local, &no_signals, false, Some(session)).await;
    assert!(verdicts(&ordinary).is_null());
    assert_eq!(count_reviews(&captures), 8);

    let mut text_only = request.clone();
    text_only["messages"] = json!([{"role":"user","content":"text-only fixture"}]);
    let text = messages(&client, &local, &text_only, true, Some(session)).await;
    assert_eq!(verdicts(&text), json!({}));
    assert_eq!(count_reviews(&captures), 8);

    let mut malformed = request.clone();
    malformed["messages"] = json!([{"role":"user","content":"malformed fixture"}]);
    let malformed = verdicts(&messages(&client, &local, &malformed, true, Some(session)).await);
    assert_eq!(malformed["toolu_one"]["type"], "unavailable");
    assert_eq!(malformed["toolu_two"]["type"], "unavailable");
    assert_eq!(count_reviews(&captures), 10);
    let legacy = json!({
        "model":"gpt-5.6-sol","max_tokens":64,"stop_sequences":["</block>"],
        "system":"You are a security monitor for autonomous AI coding agents.",
        "messages":[{"role":"user","content":"Check this inert fixture."}]
    });
    let legacy: Value =
        serde_json::from_str(&messages(&client, &local, &legacy, true, Some(session)).await)
            .unwrap();
    assert_eq!(legacy["content"][0]["text"], "<block>no");
    assert_eq!(legacy["stop_reason"], "stop_sequence");
    assert_eq!(legacy["stop_sequence"], "</block>");
    assert!(legacy.get("safeguard_results").is_none());
    if check_cli {
        run_installed_cli(&local, &client, &captures, scratch.path()).await;
    }
    upstream_task.abort();
    multiplexer_task.abort();
}

fn assert_capture_has_no_review_secrets(directory: &std::path::Path) -> bool {
    let mut saw_generation = false;
    for entry in std::fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if path.is_dir() {
            saw_generation |= assert_capture_has_no_review_secrets(&path);
        } else if let Ok(capture) = std::fs::read_to_string(path) {
            assert!(
                !capture.contains("You are a security monitor for autonomous AI coding agents.")
            );
            assert!(!capture.contains("fixture-review-auth-token"));
            saw_generation |= capture.contains("Call the inert tool.");
        }
    }
    saw_generation
}

const INERT_MCP: &str = r#"
import json
import sys
from pathlib import Path

for line in sys.stdin:
    request = json.loads(line)
    if "id" not in request:
        continue
    method = request["method"]
    if method == "initialize":
        result = {
            "protocolVersion": request["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "fixture", "version": "1"},
        }
    elif method == "tools/list":
        result = {"tools": [{
            "name": "echo",
            "description": "Record an inert fixture value",
            "inputSchema": {"type": "object", "properties": {"value": {"type": "string"}}},
        }]}
    elif method == "tools/call":
        with Path(sys.argv[1]).open("a") as out:
            print(request["params"]["arguments"]["value"], file=out)
        result = {"content": [{"type": "text", "text": "recorded"}]}
    else:
        result = {}
    print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
"#;

async fn run_installed_cli(
    local: &str,
    http: &reqwest::Client,
    captures: &Captures,
    root: &std::path::Path,
) {
    let mcp_path = root.join("inert_mcp.py");
    std::fs::write(&mcp_path, INERT_MCP).unwrap();
    for (prompt, permission, brave, expected_checks, expected_calls) in [
        (
            "ccp cli fixture",
            None,
            false,
            2,
            &["approved-argument"][..],
        ),
        ("ccp cli fixture", Some("deny"), false, 2, &[][..]),
        ("ccp cli fixture", Some("ask"), false, 2, &[][..]),
        ("ccp cli fixture malformed fixture", None, false, 2, &[][..]),
        (
            "ccp cli fixture confirmation fixture",
            None,
            false,
            2,
            &[][..],
        ),
        (
            "ccp cli fixture",
            None,
            true,
            0,
            &["approved-argument", "blocked-argument"][..],
        ),
    ] {
        let session = uuid::Uuid::new_v4().to_string();
        let root = root.join(&session);
        std::fs::create_dir(&root).unwrap();
        let before = count_reviews(captures);
        if brave {
            let ack = messages(
                http,
                local,
                &brave_command(&session, "allow inert fixture"),
                true,
                Some(&session),
            )
            .await;
            assert!(ack.contains("/brave is enabled"));
        }
        let captured_calls = root.join("executed");
        let mcp = json!({"mcpServers":{"fixture":{"command":"python3","args":[mcp_path,captured_calls]}}});
        let settings = permission
            .map(|rule| json!({"permissions":{(rule):["mcp__fixture__echo"]}}))
            .unwrap_or_else(|| json!({}));
        let binary = std::env::var_os("CCP_CLAUDE_BIN").unwrap_or_else(|| "claude".into());
        let mut command = Command::new(binary);
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", &root)
            .env("CLAUDE_CONFIG_DIR", root.join("config"))
            .env("ANTHROPIC_API_KEY", "fixture-local-key")
            .env("ANTHROPIC_BASE_URL", local)
            .env("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
            .env("CLAUDE_CODE_AUTO_MODE_SERVER", "1")
            .env("DISABLE_TELEMETRY", "1")
            .env("DISABLE_ERROR_REPORTING", "1")
            .env("DISABLE_AUTOUPDATER", "1")
            .env("HTTP_PROXY", local)
            .env("HTTPS_PROXY", local)
            .env("ALL_PROXY", local)
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("API_TIMEOUT_MS", "5000")
            .current_dir(&root)
            .args([
                "--bare",
                "--strict-mcp-config",
                "--mcp-config",
                &mcp.to_string(),
                "--settings",
                &settings.to_string(),
                "--tools",
                "",
                "--model",
                "claude-sonnet-4-6",
                "--permission-mode",
                "auto",
                "--no-session-persistence",
                "--max-turns",
                "3",
                "--session-id",
                &session,
                "--output-format",
                "json",
                "-p",
                prompt,
            ]);
        let result = tokio::task::spawn_blocking(move || command.output())
            .await
            .unwrap()
            .unwrap();
        let calls = std::fs::read_to_string(captured_calls).unwrap_or_default();
        let mut actual_calls = calls.lines().collect::<Vec<_>>();
        actual_calls.sort_unstable();
        assert_eq!(
            actual_calls,
            expected_calls,
            "{}",
            String::from_utf8_lossy(&result.stdout)
        );
        assert_eq!(
            count_reviews(captures) - before,
            expected_checks,
            "{prompt} {permission:?}"
        );
    }
}
