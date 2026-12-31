use claude_code_proxy::anthropic::{
    encode_sse_event, parse_sse_events, parse_sse_events_with_stats, schema::MessagesRequest,
};
use claude_code_proxy::auth::{AuthStorage, InMemoryAuthStore};
use claude_code_proxy::config::load_config_for_env;
use claude_code_proxy::logging::{create_logger, redact_value};
use claude_code_proxy::paths::{self, DirResolverEnv};
use claude_code_proxy::retry::{RETRY_INITIAL_DELAY_MS, RETRY_MAX_DELAY_MS, compute_backoff_delay};
use claude_code_proxy::traffic::{
    redact_traffic, sanitize_path_part, traffic_capture_enabled_for_env,
};
use serde_json::Map;
use serde_json::json;
use std::collections::HashMap;
use tempfile::TempDir;

#[test]
fn messages_fixture_and_sse_parsing() {
    let raw = std::fs::read_to_string("tests/fixtures/anthropic-message.json").unwrap();
    let req: MessagesRequest = serde_json::from_str(&raw).unwrap();
    assert_eq!(req.model.as_deref(), Some("gpt-5.4[1m]"));
    assert!(req.extra.contains_key("extra_field"));

    let raw_sse = std::fs::read_to_string("tests/fixtures/sse-basic.txt").unwrap();
    let events = parse_sse_events(raw_sse.as_bytes());
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].event, None);
    assert_eq!(events[0].data, "{\"chunk\":1}");
    assert_eq!(events[1].event.as_deref(), Some("update"));
    assert_eq!(events[1].data, "{\"text\":\"line1\"}\n{\"text\":\"line2\"}");
    assert_eq!(events[2].event.as_deref(), Some("final"));
    assert_eq!(events[2].data, "{\"done\":true}");

    let (events_with_stats, stats) = parse_sse_events_with_stats(raw_sse.as_bytes());
    assert_eq!(events_with_stats.len(), events.len());
    assert!(stats.event_count >= 2);

    let encoded = encode_sse_event(Some("message"), "{\"a\":1}\n{\"b\":2}");
    assert_eq!(
        encoded,
        b"event: message\ndata: {\"a\":1}\ndata: {\"b\":2}\n\n".to_vec()
    );
    let reparsed = parse_sse_events(&encoded);
    assert_eq!(reparsed[0].event.as_deref(), Some("message"));
    assert_eq!(reparsed[0].data, "{\"a\":1}\n{\"b\":2}");
    let first_line: serde_json::Value =
        serde_json::from_str(reparsed[0].data.lines().next().unwrap()).unwrap();
    assert_eq!(first_line["a"], json!(1));
}

#[test]
fn path_resolvers_cover_platform_rules() {
    let mut env = HashMap::new();
    env.insert("CCP_CONFIG_DIR".to_string(), "/tmp/ccp-config".to_string());
    let deps = DirResolverEnv {
        platform: "darwin".to_string(),
        home: "/home/u".into(),
        env: env.clone(),
    };
    assert_eq!(
        paths::resolve_config_dir(&deps).to_string_lossy(),
        "/tmp/ccp-config"
    );

    let deps = DirResolverEnv {
        platform: "darwin".to_string(),
        home: "/home/u".into(),
        env: HashMap::from([("XDG_CONFIG_HOME".into(), "/x".into())]),
    };
    assert_eq!(
        paths::resolve_config_dir(&deps).to_string_lossy(),
        "/home/u/.config/claude-code-proxy"
    );

    let deps = DirResolverEnv {
        platform: "linux".to_string(),
        home: "/home/u".into(),
        env: HashMap::from([("XDG_CONFIG_HOME".into(), "/x".into())]),
    };
    assert_eq!(
        paths::resolve_config_dir(&deps).to_string_lossy(),
        "/x/claude-code-proxy"
    );

    let deps = DirResolverEnv {
        platform: "win32".to_string(),
        home: "C:/Users/u".into(),
        env: HashMap::from([("APPDATA".into(), "C:/Users/u/AppData/Roaming".into())]),
    };
    assert_eq!(
        paths::resolve_config_dir(&deps).to_string_lossy(),
        "C:/Users/u/AppData/Roaming/claude-code-proxy"
    );
}

#[test]
fn xdg_config_dir_treats_empty_as_unset() {
    let home = "/test/home";
    for (xdg, override_dir, expected) in [
        (None, None, "/test/home/.config/claude-code-proxy"),
        (Some(""), None, "/test/home/.config/claude-code-proxy"),
        (Some("/test/xdg"), None, "/test/xdg/claude-code-proxy"),
        (Some("/test/xdg"), Some("/test/profile"), "/test/profile"),
    ] {
        let env = [("XDG_CONFIG_HOME", xdg), ("CCP_CONFIG_DIR", override_dir)]
            .into_iter()
            .filter_map(|(key, value)| Some((key.into(), value?.into())))
            .collect();
        assert_eq!(
            paths::resolve_config_dir_for_env("linux", home, &env).to_str(),
            Some(expected),
        );
    }
}

#[test]
fn xdg_state_dir_treats_empty_as_unset() {
    let home = "/test/home";
    for (xdg, expected) in [
        (None, "/test/home/.local/state/claude-code-proxy"),
        (Some(""), "/test/home/.local/state/claude-code-proxy"),
        (Some("/test/xdg"), "/test/xdg/claude-code-proxy"),
    ] {
        let env = xdg
            .map(|dir| ("XDG_STATE_HOME".into(), dir.into()))
            .into_iter()
            .collect();
        assert_eq!(
            paths::resolve_state_dir_for_env("linux", home, &env).to_str(),
            Some(expected),
        );
    }
}

#[test]
fn logging_redaction_and_truncation() {
    let short =
        json!({"authorization": "abc", "visible": "x", "nested": {"set-cookie": "c", "v": "y"}});
    let redacted = redact_value(short);
    assert_eq!(redacted["visible"], json!("x"));
    assert!(
        redacted["authorization"]
            .as_str()
            .unwrap()
            .contains("redacted")
    );

    let long = "a".repeat(5000);
    let long_payload = redact_value(json!({"text": long}));
    let text = long_payload["text"].as_str().unwrap();
    assert!(text.contains("[1000 more]"));
}

#[test]
fn traffic_capture_helpers() {
    let mut env = HashMap::new();
    env.insert("CCP_TRAFFIC_LOG".into(), "1".into());
    assert!(traffic_capture_enabled_for_env(&env));
    assert!(!traffic_capture_enabled_for_env(&HashMap::new()));

    assert_eq!(sanitize_path_part("a*b@c/def"), "a_b_c_def");
    let path = sanitize_path_part(
        "/a\
/path",
    );
    assert!(path.chars().all(|ch| ch != '/'));

    let sample = json!({"access_token":"abc","nested":{"chatgpt-account-id":"x","value":1}});
    let redacted = redact_traffic(&sample);
    assert!(
        redacted["access_token"]
            .as_str()
            .unwrap()
            .contains("redacted")
    );
    assert_eq!(
        redact_traffic(&json!({"user_id":"person","note":"Bearer secret"}))["user_id"],
        "[redacted len=6]"
    );
    let secrets = json!({
        "access_token":"access-secret",
        "nested":[{"refresh_token":"refresh-secret","oauth_token":"oauth-secret"}],
        "identity":{"email":"person@example.test"},
        "user":{"message":"Bearer text is ordinary message content"}
    });
    let redacted = redact_traffic(&secrets).to_string();
    for secret in [
        "access-secret",
        "refresh-secret",
        "oauth-secret",
        "person@example.test",
    ] {
        assert!(!redacted.contains(secret));
    }
    assert!(redacted.contains("Bearer text is ordinary message content"));
}

#[test]
fn retry_backoff_decisions() {
    let outcome = compute_backoff_delay(0, None);
    assert!(outcome.wait_ms >= RETRY_INITIAL_DELAY_MS / 2);
    assert!(outcome.wait_ms <= RETRY_MAX_DELAY_MS);

    let outcome_num = compute_backoff_delay(0, Some("5"));
    assert_eq!(outcome_num.wait_ms, 5000);

    let too_long = compute_backoff_delay(0, Some("120"));
    assert!(too_long.exceeds_budget);
}

#[tokio::test]
async fn auth_store_read_write_and_logout() {
    let store: InMemoryAuthStore<serde_json::Value> = InMemoryAuthStore::new();
    assert!(store.load().unwrap().is_none());
    store.save(json!({"token": "abc"})).unwrap();
    let loaded = store.load().unwrap().expect("value");
    assert_eq!(loaded["token"], json!("abc"));
    store.clear().unwrap();
    assert!(store.load().unwrap().is_none());

    let path = tempfile::tempdir().unwrap().path().join("auth.json");
    assert!(!path.exists());
}

#[test]
fn config_env_precedence_and_defaults() {
    let config = TempDir::new().unwrap();
    let mut env = HashMap::from([(
        "CCP_CONFIG_DIR".to_string(),
        config.path().to_string_lossy().into_owned(),
    )]);
    assert_eq!(load_config_for_env(&env).port, 18765);

    env.insert("PORT".to_string(), "19999".to_string());
    assert_eq!(load_config_for_env(&env).port, 19999);

    std::fs::write(
        config.path().join("config.json"),
        r#"{"port":18888,"bindAddress":"0.0.0.0"}"#,
    )
    .unwrap();
    assert_eq!(load_config_for_env(&env).port, 19999);
    assert_eq!(load_config_for_env(&env).bind_address, "0.0.0.0");
    env.remove("PORT");
    assert_eq!(load_config_for_env(&env).port, 18888);
}

#[cfg(unix)]
#[test]
fn non_unicode_config_uses_fallbacks_but_proxy_validation_stays_strict() {
    use assert_cmd::Command;
    use claude_code_proxy::providers::codex::client::validate_proxy_environment;
    use claude_code_proxy::{config, traffic};
    use std::{ffi::OsString, os::unix::ffi::OsStringExt};

    const CHILD: &str = "CCP_TEST_NON_UNICODE_CONFIG_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let cfg = config::load_config();
        assert_eq!(cfg.port, 18888);
        assert_eq!(
            config::config_override_summary_lines(&cfg),
            ["codex.fullLane (env)", "port: 18888"],
        );
        assert!(config::codex_full_lane());
        assert!(traffic::traffic_capture_enabled());
        assert_eq!(
            validate_proxy_environment().unwrap_err().to_string(),
            "invalid HTTPS_PROXY proxy URL",
        );
        return;
    }

    let temp = TempDir::new().unwrap();
    std::fs::write(temp.path().join("config.json"), r#"{"port":18888}"#).unwrap();
    let non_unicode = OsString::from_vec(vec![0xff]);
    Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "non_unicode_config_uses_fallbacks_but_proxy_validation_stays_strict",
        ])
        .env_clear()
        .envs([
            ("HOME", temp.path()),
            ("USERPROFILE", temp.path()),
            ("XDG_CONFIG_HOME", temp.path()),
            ("XDG_STATE_HOME", temp.path()),
            ("CCP_CONFIG_DIR", temp.path()),
        ])
        .env(CHILD, "1")
        .env("NO_PROXY", "127.0.0.1,localhost")
        .env("PORT", &non_unicode)
        .env("HTTPS_PROXY", &non_unicode)
        .env("CCP_CODEX_FULL_LANE", "yes")
        .env("CCP_TRAFFIC_LOG", "yes")
        .assert()
        .success()
        .stdout(predicates::str::contains("1 passed"));
}

#[test]
fn logger_factory_builds() {
    let logger = create_logger("server");
    let fields = Map::new();
    logger.debug("ready", Some(fields));
}
