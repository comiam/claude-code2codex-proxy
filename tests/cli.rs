use assert_cmd::Command;
use predicates::str::contains;
use std::env;
#[cfg(unix)]
use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    process::{Child, ExitStatus, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;

#[test]
fn version_aliases_print_expected_version() -> Result<(), Box<dyn std::error::Error>> {
    let expected = format!("claude-code-proxy {}", env!("CARGO_PKG_VERSION"));

    for arg in ["--version", "-v", "version"] {
        let mut cmd = Command::cargo_bin("claude-code-proxy")?;
        cmd.arg(arg)
            .assert()
            .success()
            .stdout(contains(expected.clone()));
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn diagnostics_tolerate_non_unicode_environment() -> Result<(), Box<dyn std::error::Error>> {
    use std::{ffi::OsString, os::unix::ffi::OsStringExt};

    let temp = TempDir::new()?;
    let command = || -> Result<Command, Box<dyn std::error::Error>> {
        let mut cmd = Command::cargo_bin("claude-code-proxy")?;
        cmd.env_clear()
            .envs([
                ("HOME", temp.path()),
                ("USERPROFILE", temp.path()),
                ("XDG_CONFIG_HOME", temp.path()),
                ("XDG_STATE_HOME", temp.path()),
                ("CCP_CONFIG_DIR", temp.path()),
            ])
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env(OsString::from_vec(b"CCP_TEST_\xff".to_vec()), "fixture")
            .env("CCP_TEST_UNUSED", OsString::from_vec(vec![0xff]));
        Ok(cmd)
    };

    command()?
        .arg("version")
        .assert()
        .success()
        .stdout(format!("claude-code-proxy {}\n", env!("CARGO_PKG_VERSION")))
        .stderr("");
    command()?
        .args(["codex", "auth", "status"])
        .assert()
        .code(1)
        .stdout("Not authenticated\n")
        .stderr("");
    Ok(())
}

#[cfg(unix)]
#[test]
fn non_unicode_explicit_profile_rejects_serve_before_binding()
-> Result<(), Box<dyn std::error::Error>> {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

    let temp = TempDir::new()?;
    let profile = temp.path().join(OsStr::from_bytes(b"selected-\xff"));
    // Keep an occupied loopback port so the baseline fails quickly if it
    // reaches listener setup instead of rejecting the configuration.
    let occupied = TcpListener::bind("127.0.0.1:0")?;
    Command::cargo_bin("claude-code-proxy")?
        .env_clear()
        .envs([
            ("HOME", temp.path()),
            ("USERPROFILE", temp.path()),
            ("XDG_CONFIG_HOME", temp.path()),
            ("XDG_STATE_HOME", temp.path()),
            ("CCP_CONFIG_DIR", &profile),
        ])
        .env("NO_PROXY", "127.0.0.1,localhost")
        .env("CCP_BIND_ADDRESS", "127.0.0.1")
        .args(["serve", "--no-monitor", "--port"])
        .arg(occupied.local_addr()?.port().to_string())
        .timeout(Duration::from_secs(5))
        .assert()
        .failure()
        .stderr(contains("CCP_CONFIG_DIR is not valid UTF-8"))
        .stdout("");
    Ok(())
}

#[test]
fn models_prints_only_codex_in_stable_order() -> Result<(), Box<dyn std::error::Error>> {
    let mut previous = None;
    for args in [&["models"][..], &["models", "--full"]] {
        let output = Command::cargo_bin("claude-code-proxy")?
            .args(args)
            .output()?;
        assert!(output.status.success());
        let stdout = String::from_utf8(output.stdout)?;
        let models = stdout.trim().strip_prefix("codex: ").unwrap();
        assert_eq!(stdout.lines().count(), 1, "{stdout}");
        let ids: Vec<_> = models.split(", ").collect();
        assert!(ids.contains(&"gpt-6.1-terra"));
        assert!(ids.contains(&"gpt-6.1-terra-fast"));
        assert!(ids.contains(&"claude-sonnet-5"));
        assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
        if let Some(previous) = previous.replace(stdout.clone()) {
            assert_eq!(stdout, previous);
        }
    }
    Ok(())
}

#[test]
fn help_describes_visible_commands_and_hides_demo() -> Result<(), Box<dyn std::error::Error>> {
    let mut cmd = Command::cargo_bin("claude-code-proxy")?;
    cmd.arg("--help");
    let output = cmd.output()?;
    assert!(output.status.success());

    let stdout = String::from_utf8(output.stdout)?;
    for description in [
        "Print version information",
        "Start the proxy server and monitor",
        "List supported provider models",
        "Manage Codex authentication",
    ] {
        assert!(stdout.contains(description), "missing: {description}");
    }
    for command in ["kimi", "cursor", "grok", "opencode", "opencode-go"] {
        assert!(!stdout.split_whitespace().any(|token| token == command));
    }
    assert!(!stdout.contains("demo"));
    assert!(!stdout.contains("mock data and no proxy server"));
    Ok(())
}

#[test]
fn invalid_command_exits_two() -> Result<(), Box<dyn std::error::Error>> {
    Command::cargo_bin("claude-code-proxy")?
        .arg("definitely-not-a-command")
        .assert()
        .failure()
        .code(2);
    Ok(())
}

#[test]
fn removed_provider_commands_are_unrecognized() -> Result<(), Box<dyn std::error::Error>> {
    for name in ["kimi", "cursor", "grok", "opencode", "opencode-go"] {
        Command::cargo_bin("claude-code-proxy")?
            .args([name, "auth", "--help"])
            .assert()
            .failure()
            .code(2)
            .stderr(contains(format!("unrecognized subcommand '{name}'")));
    }
    Ok(())
}

#[cfg(unix)]
struct ChildGuard(Child);

#[cfg(unix)]
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(unix)]
fn wait_for_service(
    child: &mut ChildGuard,
) -> Result<(TcpStream, Vec<serde_json::Value>), Box<dyn std::error::Error>> {
    let stderr = child.0.stderr.take().ok_or("missing service stderr")?;
    let (ready_tx, ready_rx) = mpsc::channel();
    let _ = thread::spawn(move || {
        let mut ready_tx = Some(ready_tx);
        let mut startup_records = Vec::new();
        for line in BufReader::new(stderr).lines() {
            let Ok(line) = line else { break };
            let Ok(record) = serde_json::from_str::<serde_json::Value>(&line) else {
                continue;
            };
            if record["msg"] == "server listening"
                && let Some(port) = record["fields"]["port"]
                    .as_u64()
                    .and_then(|port| u16::try_from(port).ok())
                && let Some(sender) = ready_tx.take()
            {
                let _ = sender.send((port, std::mem::take(&mut startup_records)));
            } else if ready_tx.is_some() {
                startup_records.push(record);
            }
        }
    });
    let (port, records) = ready_rx.recv_timeout(Duration::from_secs(15))?;
    Ok((TcpStream::connect(("127.0.0.1", port))?, records))
}

#[cfg(unix)]
fn send_signal(child: &ChildGuard, signal: &str) -> Result<(), Box<dyn std::error::Error>> {
    let status = std::process::Command::new("kill")
        .args([signal, &child.0.id().to_string()])
        .status()?;
    if !status.success() {
        return Err(format!("kill {signal} failed with {status}").into());
    }
    Ok(())
}

#[cfg(unix)]
fn wait_for_exit(
    child: &mut ChildGuard,
    timeout: Duration,
) -> Result<ExitStatus, Box<dyn std::error::Error>> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.0.try_wait()? {
            return Ok(status);
        }
        if Instant::now() >= deadline {
            return Err("plain service did not exit after the second signal".into());
        }
        thread::sleep(Duration::from_millis(20));
    }
}

#[cfg(unix)]
fn plain_service_exits_on_second_signal(signal: &str) -> Result<(), Box<dyn std::error::Error>> {
    let upstream = TcpListener::bind("127.0.0.1:0")?;
    let upstream_url = format!("http://{}", upstream.local_addr()?);
    let (accepted_tx, accepted_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let fixture = thread::spawn(move || {
        let (stream, _) = upstream.accept().unwrap();
        accepted_tx.send(()).unwrap();
        let _ = release_rx.recv();
        drop(stream);
    });

    let config = TempDir::new()?;
    let auth_dir = config.path().join("codex");
    std::fs::create_dir_all(&auth_dir)?;
    std::fs::write(
        auth_dir.join("auth.json"),
        r#"{"access":"test","refresh":"test","expires":4102444800000,"account_id":"acct_test"}"#,
    )?;
    let child = std::process::Command::new(env!("CARGO_BIN_EXE_claude-code-proxy"))
        .env_clear()
        .args(["serve", "--no-monitor", "--port", "0"])
        .env("CCP_BIND_ADDRESS", "127.0.0.1")
        .env("CCP_LOG_STDERR", "1")
        .env("HOME", config.path())
        .env("USERPROFILE", config.path())
        .env("XDG_CONFIG_HOME", config.path())
        .env("XDG_STATE_HOME", config.path())
        .env("CCP_CONFIG_DIR", config.path())
        .env("CCP_CODEX_BASE_URL", upstream_url)
        .env("CCP_CODEX_TRANSPORT", "http")
        .env("NO_PROXY", "127.0.0.1,localhost")
        .env("no_proxy", "127.0.0.1,localhost")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut child = ChildGuard(child);
    let (mut downstream, _) = wait_for_service(&mut child)?;
    let body =
        br#"{"model":"gpt-5.5","max_tokens":64,"messages":[{"role":"user","content":"hello"}]}"#;
    write!(
        downstream,
        "POST /v1/messages HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    downstream.write_all(body)?;
    accepted_rx.recv_timeout(Duration::from_secs(20))?;

    send_signal(&child, signal)?;
    thread::sleep(Duration::from_millis(200));
    assert!(child.0.try_wait()?.is_none());
    send_signal(&child, signal)?;
    let status = wait_for_exit(&mut child, Duration::from_secs(2));
    let _ = release_tx.send(());
    fixture.join().unwrap();

    assert_eq!(status?.code(), Some(130));
    Ok(())
}

#[cfg(unix)]
#[test]
fn plain_service_exits_on_second_ctrl_c() -> Result<(), Box<dyn std::error::Error>> {
    plain_service_exits_on_second_signal("-INT")
}

#[cfg(unix)]
#[test]
fn plain_service_exits_on_second_sigterm() -> Result<(), Box<dyn std::error::Error>> {
    plain_service_exits_on_second_signal("-TERM")
}

#[cfg(unix)]
#[test]
fn legacy_alias_selection_warns_once_and_still_serves_codex()
-> Result<(), Box<dyn std::error::Error>> {
    for (file_alias, env_alias, warnings) in [
        ("kimi", None, 1),
        ("codex", Some("kimi"), 1),
        ("kimi", Some("kimi"), 1),
        ("kimi", Some("codex"), 0),
        ("private-legacy-setting", None, 0),
    ] {
        use std::io::Read;
        let dir = TempDir::new()?;
        let config_path = dir.path().join("config.json");
        // Retired backend sections are ignored even if they no longer match their old schema.
        let config = serde_json::json!({
            "aliasProvider": file_alias,
            "kimi": {"baseUrl": {"retired": "private-backend-value"}},
            "cursor": true,
            "grok": 1,
            "opencode": "private-key",
            "codex": {"responsesApi": true}
        });
        let original = config.to_string();
        std::fs::write(&config_path, &original)?;
        let mut legacy_auth = Vec::new();
        for root in [
            dir.path().to_owned(),
            dir.path().join(".config/claude-code-proxy"),
        ] {
            for provider in ["cursor", "grok", "kimi"] {
                let path = root.join(provider).join("auth.json");
                std::fs::create_dir_all(path.parent().unwrap())?;
                let bytes =
                    format!("{{\r\n  \"access\": \"synthetic-{provider}\"\r\n}}\n").into_bytes();
                std::fs::write(&path, &bytes)?;
                legacy_auth.push((path, bytes));
            }
        }
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_claude-code-proxy"));
        cmd.env_clear()
            .args(["serve", "--no-monitor", "--port", "0"])
            .env("CCP_BIND_ADDRESS", "127.0.0.1")
            .env("CCP_LOG_STDERR", "1")
            .env("CCP_CODEX_BASE_URL", "http://127.0.0.1:1/responses")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        for key in [
            "HOME",
            "USERPROFILE",
            "XDG_CONFIG_HOME",
            "XDG_STATE_HOME",
            "CCP_CONFIG_DIR",
        ] {
            cmd.env(key, dir.path());
        }
        if let Some(alias) = env_alias {
            cmd.env("CCP_ALIAS_PROVIDER", alias);
        }
        let mut child = ChildGuard(cmd.spawn()?);
        let (mut conn, records) = wait_for_service(&mut child)?;
        let matching: Vec<_> = records
            .iter()
            .filter(|record| record["msg"] == "legacy_alias_provider_ignored")
            .collect();
        assert_eq!(matching.len(), warnings, "{records:?}");
        for warning in matching {
            assert_eq!(warning["level"], "warn");
            for private in [
                "kimi",
                "private-legacy-setting",
                "private-backend-value",
                "private-key",
            ] {
                assert!(!warning.to_string().contains(private));
            }
        }
        let payload = r#"{"model":"sonnet","messages":[{"role":"user","content":"hello"}]}"#;
        let listen = conn.peer_addr()?;
        conn.set_read_timeout(Some(Duration::from_secs(5)))?;
        write!(
            conn,
            "POST /v1/messages/count_tokens HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{payload}",
            payload.len()
        )?;
        let mut response = String::new();
        conn.read_to_string(&mut response)?;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains("input_tokens"));
        let mut native = TcpStream::connect(listen)?;
        native.set_read_timeout(Some(Duration::from_secs(5)))?;
        native.write_all(b"POST /v1/responses HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 1\r\n\r\n{")?;
        let mut response = String::new();
        native.read_to_string(&mut response)?;
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(response.contains("invalid_json"));
        assert_eq!(std::fs::read(config_path)?, original.as_bytes());
        for (path, expected) in legacy_auth {
            assert_eq!(
                std::fs::read(&path)?,
                expected,
                "{} changed",
                path.display()
            );
        }
    }
    Ok(())
}
