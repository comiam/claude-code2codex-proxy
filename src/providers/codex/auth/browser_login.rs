use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

use super::constants::{ISSUER, OAUTH_PORT};
use super::jwt::TokenResponse;
use super::pkce::{
    PkceCodes, build_authorize_url, exchange_code_for_tokens, generate_pkce, generate_state,
};

const BROWSER_LOGIN_TIMEOUT: Duration = Duration::from_secs(300);
const CALLBACK_READ_TIMEOUT: Duration = Duration::from_secs(5);
type CodeExchange = fn(&str, &str, &PkceCodes, &str) -> anyhow::Result<TokenResponse>;

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

pub struct BrowserLoginConfig {
    pub issuer: String,
    pub port: u16,
    pub timeout: Duration,
}

impl BrowserLoginConfig {
    pub fn new(issuer: impl Into<String>) -> Self {
        Self {
            issuer: issuer.into(),
            port: OAUTH_PORT,
            timeout: BROWSER_LOGIN_TIMEOUT,
        }
    }

    fn redirect_uri(&self) -> String {
        format!("http://localhost:{}/auth/callback", self.port)
    }
}

// ---------------------------------------------------------------------------
// Query parsing helpers
// ---------------------------------------------------------------------------

fn parse_query(query: &str) -> HashMap<String, String> {
    let mut params = HashMap::new();
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        params.insert(key.into_owned(), value.into_owned());
    }
    params
}

fn extract_request_path_and_query(stream: &mut TcpStream) -> Option<(String, String)> {
    let mut buf = [0; 4096];
    let n = stream.read(&mut buf).ok()?;
    let request = String::from_utf8_lossy(&buf[..n]);

    // Parse first line: GET /path?query HTTP/1.1
    let first_line = request.lines().next()?;
    let mut parts = first_line.split_whitespace();
    let _method = parts.next()?;
    let path_and_query = parts.next()?;

    let mut split = path_and_query.splitn(2, '?');
    let path = split.next().unwrap_or("").to_string();
    let query = split.next().unwrap_or("").to_string();

    Some((path, query))
}

fn write_response(stream: &mut TcpStream, status: u16, content_type: &str, body: &str) {
    let status_line = match status {
        200 => "200 OK",
        400 => "400 Bad Request",
        404 => "404 Not Found",
        500 => "500 Internal Server Error",
        _ => "500 Internal Server Error",
    };
    let response = format!(
        "HTTP/1.1 {status_line}\r\nContent-Length: {}\r\nContent-Type: {content_type}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

// ---------------------------------------------------------------------------
// Main browser login flow
// ---------------------------------------------------------------------------

pub fn run_browser_login() -> Result<TokenResponse, anyhow::Error> {
    let config = BrowserLoginConfig::new(ISSUER);
    run_browser_login_with_config(&config)
}

pub fn run_browser_login_with_config(
    config: &BrowserLoginConfig,
) -> Result<TokenResponse, anyhow::Error> {
    let pkce = generate_pkce();
    let state = generate_state();
    let redirect_uri = config.redirect_uri();
    let auth_url = build_authorize_url(&config.issuer, &redirect_uri, &pkce, &state)?;

    let listener = TcpListener::bind(format!("127.0.0.1:{}", config.port))
        .map_err(|e| anyhow::anyhow!("Failed to bind to port {}: {e}", config.port))?;

    listener
        .set_nonblocking(true)
        .map_err(|e| anyhow::anyhow!("Failed to set non-blocking: {e}"))?;

    println!("Open this URL in your browser to authorize:\n\n  {auth_url}\n");

    wait_for_callback(
        &listener,
        config,
        &redirect_uri,
        &pkce,
        &state,
        exchange_code_for_tokens,
    )
}

fn wait_for_callback(
    listener: &TcpListener,
    config: &BrowserLoginConfig,
    redirect_uri: &str,
    pkce: &PkceCodes,
    state: &str,
    exchange: CodeExchange,
) -> Result<TokenResponse, anyhow::Error> {
    let deadline = std::time::Instant::now() + config.timeout;

    loop {
        if std::time::Instant::now() >= deadline {
            anyhow::bail!("OAuth timeout");
        }

        match listener.accept() {
            Ok((mut stream, _)) => {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    anyhow::bail!("OAuth timeout");
                }
                let read_timeout = remaining.min(CALLBACK_READ_TIMEOUT);
                match handle_callback_with_timeout(
                    &mut stream,
                    &config.issuer,
                    redirect_uri,
                    pkce,
                    state,
                    read_timeout,
                    exchange,
                ) {
                    // Ignore unrelated or malformed requests and keep waiting for
                    // the actual OAuth callback.
                    Ok(None) => continue,
                    Ok(Some(tokens)) => return Ok(tokens),
                    Err(e) => return Err(e),
                }
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => {
                anyhow::bail!("Server error: {e}");
            }
        }
    }
}

#[cfg(test)]
fn exchange_from_local_fixture(
    issuer: &str,
    code: &str,
    pkce: &PkceCodes,
    redirect_uri: &str,
) -> anyhow::Result<TokenResponse> {
    let client = reqwest::blocking::Client::builder().no_proxy().build()?;
    super::pkce::exchange_code_with_client(&client, issuer, code, pkce, redirect_uri)
}

#[cfg(test)]
fn handle_callback(
    stream: &mut TcpStream,
    issuer: &str,
    redirect_uri: &str,
    pkce: &PkceCodes,
    state: &str,
) -> Result<Option<TokenResponse>, anyhow::Error> {
    handle_callback_with_timeout(
        stream,
        issuer,
        redirect_uri,
        pkce,
        state,
        CALLBACK_READ_TIMEOUT,
        exchange_from_local_fixture,
    )
}

fn handle_callback_with_timeout(
    stream: &mut TcpStream,
    issuer: &str,
    redirect_uri: &str,
    pkce: &PkceCodes,
    state: &str,
    read_timeout: Duration,
    exchange: CodeExchange,
) -> Result<Option<TokenResponse>, anyhow::Error> {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(read_timeout));

    let (path, query) = match extract_request_path_and_query(stream) {
        Some(pair) => pair,
        None => {
            write_response(stream, 400, "text/plain", "Bad request");
            return Ok(None);
        }
    };

    if path != "/auth/callback" {
        write_response(stream, 404, "text/plain", "Not found");
        return Ok(None);
    }

    let params = parse_query(&query);

    if params.get("state").map(String::as_str) != Some(state) {
        write_response(stream, 400, "text/plain", "Auth failed: Invalid callback");
        return Ok(None);
    }

    if let Some(error) = params.get("error") {
        if error.is_empty() {
            write_response(stream, 400, "text/plain", "Auth failed: Invalid callback");
            return Ok(None);
        }
        write_response(stream, 400, "text/plain", "Authorization declined");
        anyhow::bail!("OAuth authorization declined");
    }

    let Some(code) = params.get("code").filter(|code| !code.is_empty()) else {
        write_response(stream, 400, "text/plain", "Auth failed: Invalid callback");
        return Ok(None);
    };

    match exchange(issuer, code, pkce, redirect_uri) {
        Ok(tokens) => {
            write_response(
                stream,
                200,
                "text/html",
                "<html><body><h1>Authorization response received</h1><p>Check the terminal to see whether credentials were saved.</p></body></html>",
            );
            Ok(Some(tokens))
        }
        Err(e) => {
            write_response(
                stream,
                500,
                "text/plain",
                "Token exchange failed. Check the terminal.",
            );
            Err(e)
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::codex::auth::test_http;
    use std::io::{Read, Write};

    /// A minimal TCP-based mock auth server for browser login tests.
    struct MockBrowserLoginAuthServer {
        server: test_http::MockServer,
    }

    impl MockBrowserLoginAuthServer {
        fn new() -> Self {
            let server = test_http::spawn_mock_server(
                "mock browser login auth server should become ready",
                |request| {
                    if request.contains("/oauth/token") {
                        let body = r#"{"access_token":"bt_at","refresh_token":"bt_rt","expires_in":3600,"id_token":"bt_id"}"#;
                        test_http::json_response(200, body)
                    } else {
                        test_http::json_response(404, r#"{"error":"not found"}"#)
                    }
                },
            );
            Self { server }
        }

        fn url(&self) -> &str {
            &self.server.url
        }
    }

    #[test]
    fn handle_callback_ignores_wrong_path() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();

        let handle = std::thread::spawn(move || {
            loop {
                if let Ok((mut stream, _)) = listener.accept() {
                    let result = handle_callback(
                        &mut stream,
                        "http://fake-issuer",
                        "http://localhost:1455/auth/callback",
                        &PkceCodes {
                            verifier: "v".into(),
                            challenge: "c".into(),
                        },
                        "test_state",
                    );
                    assert!(
                        matches!(result, Ok(None)),
                        "non-callback request must return Ok(None)"
                    );
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        });

        let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let response = test_http::send_get(addr, "/wrong/path");
        handle.join().unwrap();
        assert!(response.contains("404"), "unexpected response: {response}");
        assert!(
            response.contains("Not found"),
            "unexpected response: {response}"
        );
    }

    #[test]
    fn callback_read_timeout_bounds_silent_connections() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            handle_callback_with_timeout(
                &mut stream,
                "http://fake-issuer",
                "http://localhost:1455/auth/callback",
                &PkceCodes {
                    verifier: "v".into(),
                    challenge: "c".into(),
                },
                "test_state",
                Duration::from_millis(100),
                exchange_from_local_fixture,
            )
        });

        let started = std::time::Instant::now();
        let _silent_client = TcpStream::connect(addr).unwrap();
        let result = handle.join().unwrap();
        assert!(matches!(result, Ok(None)));
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "silent connection exceeded its read timeout: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn callback_rejects_wrong_state() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();

        let handle = std::thread::spawn(move || {
            let pkce = PkceCodes {
                verifier: "v".into(),
                challenge: "c".into(),
            };
            loop {
                if let Ok((mut stream, _)) = listener.accept() {
                    let result = handle_callback(
                        &mut stream,
                        "http://fake-issuer",
                        "http://localhost:1455/auth/callback",
                        &pkce,
                        "expected_state",
                    );
                    assert!(matches!(result, Ok(None)));
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        });

        let addr: std::net::SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
        let response = test_http::send_get(addr, "/auth/callback?code=test_code&state=wrong_state");
        handle.join().unwrap();
        assert!(response.contains("400"));
        assert!(response.contains("Invalid callback"));
    }

    #[test]
    fn callback_rejects_missing_code() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();

        let handle = std::thread::spawn(move || {
            let pkce = PkceCodes {
                verifier: "v".into(),
                challenge: "c".into(),
            };
            loop {
                if let Ok((mut stream, _)) = listener.accept() {
                    let result = handle_callback(
                        &mut stream,
                        "http://fake-issuer",
                        "http://localhost:1455/auth/callback",
                        &pkce,
                        "state",
                    );
                    assert!(matches!(result, Ok(None)));
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        });

        let addr: std::net::SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
        let response = test_http::send_get(addr, "/auth/callback?state=state");
        handle.join().unwrap();
        assert!(response.contains("400"));
    }

    #[test]
    fn callback_rejects_error_param() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();

        let handle = std::thread::spawn(move || {
            let pkce = PkceCodes {
                verifier: "v".into(),
                challenge: "c".into(),
            };
            loop {
                if let Ok((mut stream, _)) = listener.accept() {
                    let result = handle_callback(
                        &mut stream,
                        "http://fake-issuer",
                        "http://localhost:1455/auth/callback",
                        &pkce,
                        "state",
                    );
                    assert_eq!(
                        result.err().unwrap().to_string(),
                        "OAuth authorization declined"
                    );
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        });

        let addr: std::net::SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
        let response = test_http::send_get(addr, "/auth/callback?error=access_denied&state=state");
        handle.join().unwrap();
        assert!(response.contains("400"));
        assert!(response.contains("Authorization declined"));
        assert!(!response.contains("access_denied"));
    }

    #[test]
    fn browser_login_exchanges_current_code_after_stale_tab_without_claiming_persist() {
        let auth_server = MockBrowserLoginAuthServer::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let config = BrowserLoginConfig {
            issuer: auth_server.url().to_string(),
            port: addr.port(),
            timeout: Duration::from_secs(2),
        };

        let handle = std::thread::spawn(move || {
            wait_for_callback(
                &listener,
                &config,
                &config.redirect_uri(),
                &PkceCodes {
                    verifier: "test_verifier".into(),
                    challenge: "test_challenge".into(),
                },
                "current_tab",
                exchange_from_local_fixture,
            )
        });

        let stale = test_http::send_get(addr, "/auth/callback?error=access_denied&state=old_tab");
        assert!(stale.starts_with("HTTP/1.1 400"));
        assert!(stale.contains("Invalid callback"));
        let current = test_http::send_get(addr, "/auth/callback?code=test_code&state=current_tab");
        let tokens = handle.join().unwrap().unwrap();
        assert_eq!(tokens.access_token, "bt_at");
        assert_eq!(tokens.refresh_token, "bt_rt");
        assert!(current.starts_with("HTTP/1.1 200"));
        assert!(current.contains("Check the terminal"));
        assert!(!current.contains("Authorization Successful"));

        // The CLI still has to write these credentials, and that write may fail.
        use super::super::{manager::CodexAuthManager, token_store::CodexTokenStore};
        use crate::auth::FileAuthStore;
        let temp = tempfile::tempdir().unwrap();
        let auth = temp.path().join("auth.json");
        std::fs::create_dir(temp.path().join("auth.json.lock")).unwrap();
        let file = auth.to_string_lossy().into_owned();
        let store = CodexTokenStore::new(FileAuthStore::new(file.clone(), file));
        let manager = CodexAuthManager::with_test_issuer(store, auth_server.url().to_string());
        assert!(manager.persist_initial_tokens(&tokens).is_err());
        assert!(!auth.exists());
    }

    #[test]
    fn callback_exchange_failure_returns_error() {
        let fail_server = test_http::spawn_mock_server(
            "mock browser login failure server should become ready",
            |request| {
                let body = if request.contains("/oauth/token") {
                    r#"{"error":"bad exchange"}"#
                } else {
                    r#"{"error":"nf"}"#
                };
                test_http::json_response(500, body)
            },
        );
        let fail_issuer = fail_server.url.clone();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();

        let fail_issuer_clone = fail_issuer.clone();
        let handle = std::thread::spawn(move || {
            let pkce = PkceCodes {
                verifier: "v".into(),
                challenge: "c".into(),
            };
            loop {
                if let Ok((mut stream, _)) = listener.accept() {
                    let result = handle_callback(
                        &mut stream,
                        &fail_issuer_clone,
                        &format!("http://localhost:{port}/auth/callback"),
                        &pkce,
                        "expected_state",
                    );
                    assert!(result.is_err());
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        });

        let addr: std::net::SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
        let response =
            test_http::send_get(addr, "/auth/callback?code=test_code&state=expected_state");
        handle.join().unwrap();
        assert!(response.contains("500"), "unexpected response: {response}");
        assert!(
            response.contains("Token exchange failed") && !response.contains("bad exchange"),
            "unexpected response: {response}"
        );
        drop(fail_server);
    }

    #[test]
    fn browser_login_ignores_unrelated_and_incomplete_callbacks_until_deadline() {
        // Malformed and unrelated requests must not terminate an in-flight login.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let config = BrowserLoginConfig {
            issuer: "http://fake-issuer".into(),
            port,
            timeout: Duration::from_secs(2),
        };

        let handle = std::thread::spawn(move || {
            run_browser_login_with_config(&config).map_err(|err| err.to_string())
        });

        let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        // Wait for the login thread to bind. A bare connect is itself a
        // non-callback probe and must not kill the login either.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if std::net::TcpStream::connect(addr).is_ok() {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "login thread did not bind in time"
            );
            std::thread::sleep(Duration::from_millis(10));
        }

        let mut malformed_stream = TcpStream::connect(addr).unwrap();
        malformed_stream.write_all(b"GET\r\n").unwrap();
        let mut malformed_response = String::new();
        malformed_stream
            .read_to_string(&mut malformed_response)
            .unwrap();
        assert!(
            malformed_response.contains("400"),
            "unexpected response: {malformed_response}"
        );

        let response = test_http::send_get(addr, "/");
        assert!(response.contains("404"), "unexpected response: {response}");

        let response = test_http::send_get(addr, "/auth/callback?error=access_denied");
        assert!(response.contains("400"), "unexpected response: {response}");

        let result = handle.join().unwrap();
        assert!(
            matches!(result, Err(ref err) if err == "OAuth timeout"),
            "A callback without state must not terminate browser login: {result:?}"
        );
    }

    #[test]
    fn browser_login_times_out() {
        // Get a free port nobody is sending callbacks to
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let config = BrowserLoginConfig {
            issuer: "http://fake-issuer".into(),
            port,
            timeout: Duration::from_millis(100),
        };

        // run_browser_login_with_config will bind to the port and timeout
        let result = run_browser_login_with_config(&config);
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("OAuth timeout"),
            "expected OAuth timeout error"
        );
    }
}
