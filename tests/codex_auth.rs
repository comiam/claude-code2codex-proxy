use assert_cmd::Command;
use tempfile::TempDir;

/// Run a codex auth command with a temp config dir that isolates
/// from the real user config. Overrides HOME so the legacy config
/// fallback also resolves within the temp dir.
fn codex_cmd(action: &str) -> (Command, TempDir) {
    let temp = TempDir::new().unwrap();
    let mut cmd = Command::cargo_bin("claude-code-proxy").unwrap();
    cmd.env_clear()
        .env("NO_PROXY", "127.0.0.1,localhost")
        .args(["codex", "auth", action]);
    for key in [
        "HOME",
        "USERPROFILE",
        "XDG_CONFIG_HOME",
        "XDG_STATE_HOME",
        "CCP_CONFIG_DIR",
    ] {
        cmd.env(key, temp.path());
    }
    (cmd, temp)
}

#[test]
fn codex_auth_status_reads_stored_auth() -> Result<(), Box<dyn std::error::Error>> {
    let (mut cmd, temp) = codex_cmd("status");
    let auth_dir = temp.path().join("codex");
    std::fs::create_dir_all(&auth_dir)?;
    std::fs::write(
        auth_dir.join("auth.json"),
        r#"{"access":"a","refresh":"r","expires":4102444800000,"accountId":"acct_1"}"#,
    )?;
    let output = cmd.assert().success().get_output().stdout.clone();
    let out = String::from_utf8(output)?;
    let lines: Vec<_> = out.lines().collect();
    assert_eq!(lines.len(), 3, "{out}");
    assert_eq!(lines[0], "Account: acct_1");
    assert!(
        lines[1].starts_with("Expires: 2100-01-01T00:00:00.000Z (in "),
        "{out}"
    );
    assert!(lines[1].ends_with("s)"), "{out}");
    assert!(lines[2].starts_with("Storage: "), "{out}");
    assert!(!out.contains("Auth path:"));
    assert!(!out.contains("Authenticated: true"));
    Ok(())
}

#[test]
fn codex_auth_status_reads_legacy_account_id_key() -> Result<(), Box<dyn std::error::Error>> {
    let (mut cmd, temp) = codex_cmd("status");
    let auth_dir = temp.path().join("codex");
    std::fs::create_dir_all(&auth_dir)?;
    std::fs::write(
        auth_dir.join("auth.json"),
        r#"{"access":"a","refresh":"r","expires":4102444800000,"account_id":"acct_2"}"#,
    )?;
    let output = cmd.assert().success().get_output().stdout.clone();
    let out = String::from_utf8(output)?;
    let lines: Vec<_> = out.lines().collect();
    assert_eq!(lines.len(), 3, "{out}");
    assert_eq!(lines[0], "Account: acct_2");
    Ok(())
}

#[test]
fn codex_auth_status_no_auth() -> Result<(), Box<dyn std::error::Error>> {
    let (mut cmd, _temp) = codex_cmd("status");
    let output = cmd.output()?;
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(String::from_utf8(output.stdout)?, "Not authenticated\n");
    Ok(())
}

#[test]
fn codex_auth_status_shows_storage_path() -> Result<(), Box<dyn std::error::Error>> {
    let (mut cmd, temp) = codex_cmd("status");
    let auth_dir = temp.path().join("codex");
    std::fs::create_dir_all(&auth_dir)?;
    std::fs::write(
        auth_dir.join("auth.json"),
        r#"{"access":"a","refresh":"r","expires":4102444800000,"accountId":"acct_3"}"#,
    )?;
    let output = cmd.assert().success().get_output().stdout.clone();
    let out = String::from_utf8(output)?;
    assert!(out.contains("Storage:"), "{out}");
    assert!(!out.contains("Auth path:"), "{out}");
    Ok(())
}

#[test]
fn codex_auth_status_no_account_id_shows_none() -> Result<(), Box<dyn std::error::Error>> {
    let (mut cmd, temp) = codex_cmd("status");
    let auth_dir = temp.path().join("codex");
    std::fs::create_dir_all(&auth_dir)?;
    std::fs::write(
        auth_dir.join("auth.json"),
        r#"{"access":"a","refresh":"r","expires":4102444800000}"#,
    )?;
    let output = cmd.output()?;
    let out = String::from_utf8(output.stdout)?;
    assert!(output.status.success());
    assert!(out.contains("Account: (none)"), "{out}");
    assert!(!out.contains("Auth path:"), "{out}");
    assert!(!out.contains("Authenticated: true"), "{out}");
    Ok(())
}

#[test]
fn codex_auth_status_expired_auth_shows_negative_seconds() -> Result<(), Box<dyn std::error::Error>>
{
    let (mut cmd, temp) = codex_cmd("status");
    let auth_dir = temp.path().join("codex");
    std::fs::create_dir_all(&auth_dir)?;
    std::fs::write(
        auth_dir.join("auth.json"),
        r#"{"access":"a","refresh":"r","expires":946684800000,"accountId":"acct_1"}"#,
    )?;
    let output = cmd.assert().success().get_output().stdout.clone();
    let out = String::from_utf8(output)?;
    let lines: Vec<_> = out.lines().collect();
    assert_eq!(lines.len(), 3, "{out}");
    assert!(lines[0].starts_with("Account:"));
    assert!(
        lines[1].starts_with("Expires: 2000-01-01T00:00:00.000Z (in -"),
        "{out}"
    );
    assert!(lines[2].starts_with("Storage: "), "{out}");
    Ok(())
}

#[test]
fn codex_auth_logout_without_credentials_is_success() {
    let (mut cmd, _temp) = codex_cmd("logout");
    cmd.assert().success().stdout("Logged out\n");
}

#[test]
fn codex_auth_local_actions_ignore_invalid_proxy_environment() {
    let (mut status, _status_dir) = codex_cmd("status");
    status
        .env("HTTPS_PROXY", "http://")
        .assert()
        .code(1)
        .stdout("Not authenticated\n");
    let (mut logout, _logout_dir) = codex_cmd("logout");
    logout
        .env("HTTPS_PROXY", "http://")
        .assert()
        .success()
        .stdout("Logged out\n");
}

#[test]
fn codex_auth_help_preserves_all_actions() {
    let (mut cmd, _temp) = codex_cmd("--help");
    let output = cmd.output().unwrap();
    assert!(output.status.success());
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    for action in ["login", "device", "status", "logout"] {
        assert!(
            stdout
                .lines()
                .any(|line| line.split_whitespace().next() == Some(action)),
            "{stdout}"
        );
    }
}

const LEGACY_MARKER: &str = r#"{"access":"legacy-access","refresh":"legacy-refresh","expires":4102444800000,"accountId":"legacy-account"}"#;
const PROFILE_MARKER: &str = r#"{"access":"profile-access","refresh":"profile-refresh","expires":4102444800000,"accountId":"profile-account"}"#;

fn legacy_auth_in(home: &std::path::Path) -> std::path::PathBuf {
    let file = home.join(".config/claude-code-proxy/codex/auth.json");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, LEGACY_MARKER).unwrap();
    file
}

#[test]
fn codex_auth_status_reports_the_selected_primary_or_legacy_file() {
    let (mut status, home) = codex_cmd("status");
    let legacy = legacy_auth_in(home.path());
    let xdg = home.path().join("xdg");
    let primary = xdg.join("claude-code-proxy/codex/auth.json");
    status
        .env_remove("CCP_CONFIG_DIR")
        .env("XDG_CONFIG_HOME", &xdg);
    let legacy_output = status.assert().success().get_output().stdout.clone();
    let legacy_output = String::from_utf8(legacy_output).unwrap();
    assert!(legacy_output.contains("Account: legacy-account"));
    assert!(legacy_output.contains(&format!("Storage: {}", legacy.display())));

    std::fs::create_dir_all(primary.parent().unwrap()).unwrap();
    std::fs::write(&primary, PROFILE_MARKER).unwrap();
    let primary_output = status.assert().success().get_output().stdout.clone();
    let primary_output = String::from_utf8(primary_output).unwrap();
    assert!(primary_output.contains("Account: profile-account"));
    assert!(primary_output.contains(&format!("Storage: {}", primary.display())));
}

#[test]
fn codex_auth_explicit_empty_profile_does_not_read_home_legacy() {
    let (mut status, home) = codex_cmd("status");
    let profile = TempDir::new().unwrap();
    let legacy = legacy_auth_in(home.path());
    status
        .env("CCP_CONFIG_DIR", profile.path())
        .assert()
        .code(1)
        .stdout("Not authenticated\n");
    assert_eq!(std::fs::read_to_string(legacy).unwrap(), LEGACY_MARKER);
    assert!(!profile.path().join("codex/auth.json").exists());
}

#[test]
fn codex_auth_explicit_logout_clears_only_the_selected_profile() {
    let (mut logout, home) = codex_cmd("logout");
    let profile = TempDir::new().unwrap();
    let legacy = legacy_auth_in(home.path());
    let selected = profile.path().join("codex/auth.json");
    std::fs::create_dir_all(selected.parent().unwrap()).unwrap();
    std::fs::write(&selected, PROFILE_MARKER).unwrap();

    logout
        .env("CCP_CONFIG_DIR", profile.path())
        .assert()
        .success()
        .stdout("Logged out\n");
    assert!(!selected.exists());
    assert_eq!(std::fs::read_to_string(legacy).unwrap(), LEGACY_MARKER);
}

// On macOS, a regression could reach the real Keychain, especially on logout.
#[cfg(all(unix, not(target_os = "macos")))]
fn assert_profile_rejected(action: &str) {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt, time::Duration};

    let (mut cmd, home) = codex_cmd(action);
    let legacy = legacy_auth_in(home.path());
    let profile = home.path().join(OsStr::from_bytes(b"selected-\xff"));
    let selected = profile.join("codex/auth.json");
    std::fs::create_dir_all(selected.parent().unwrap()).unwrap();
    std::fs::write(&selected, PROFILE_MARKER).unwrap();

    let result = cmd
        .env("CCP_CONFIG_DIR", &profile)
        .timeout(Duration::from_secs(5))
        .output()
        .unwrap();
    assert_eq!(
        std::fs::read(&legacy).as_deref().ok(),
        Some(LEGACY_MARKER.as_bytes())
    );
    assert_eq!(std::fs::read(&selected).unwrap(), PROFILE_MARKER.as_bytes());
    assert!(!legacy.with_extension("json.lock").exists());
    assert!(!selected.with_extension("json.lock").exists());
    assert!(
        !home
            .path()
            .join("claude-code-proxy/codex/auth.json.lock")
            .exists()
    );
    let error = "CCP_CONFIG_DIR is not valid UTF-8";
    if action == "status" {
        // Bad configuration is an error, not the "Not authenticated" exit status.
        assert_eq!(result.status.code(), Some(2), "{result:?}");
        assert_eq!(String::from_utf8_lossy(&result.stdout).trim_end(), error);
    } else {
        assert_eq!(result.status.code(), Some(1), "{result:?}");
        assert!(result.stdout.is_empty(), "{result:?}");
        assert!(
            String::from_utf8_lossy(&result.stderr).contains(error),
            "{result:?}"
        );
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
#[test]
fn non_unicode_explicit_profile_rejects_status() {
    assert_profile_rejected("status");
}

#[cfg(all(unix, not(target_os = "macos")))]
#[test]
fn non_unicode_explicit_profile_rejects_logout() {
    assert_profile_rejected("logout");
}

#[test]
fn codex_auth_default_profile_still_accepts_home_legacy() {
    let (mut status, home) = codex_cmd("status");
    let legacy = legacy_auth_in(home.path());
    let output = status
        .env_remove("CCP_CONFIG_DIR")
        .assert()
        .success()
        .get_output()
        .clone();
    assert!(String::from_utf8_lossy(&output.stdout).starts_with("Account: legacy-account\n"));
    assert_eq!(std::fs::read_to_string(legacy).unwrap(), LEGACY_MARKER);
}
