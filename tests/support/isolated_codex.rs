/// Rerun one test without ambient config, credentials, or process-global env
/// mutation that could race other tests. The config override disables Keychain;
/// HOME also isolates the file store's legacy credential fallback.
pub fn rerun_without_credentials(test_name: &str) -> bool {
    if std::env::var("CCP_TEST_ISOLATED_CODEX").as_deref() == Ok(test_name) {
        return false;
    }
    let isolated = tempfile::TempDir::new().unwrap();
    // Keep an unconfigured child on loopback but let mock tests replace this file.
    std::fs::write(
        isolated.path().join("config.json"),
        r#"{"codex":{"baseUrl":"http://127.0.0.1:1/responses"}}"#,
    )
    .unwrap();
    assert_cmd::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test_name, "--nocapture"])
        .env_clear()
        .env("CCP_TEST_ISOLATED_CODEX", test_name)
        .env("CCP_CONFIG_DIR", isolated.path())
        .env("HOME", isolated.path())
        .env("USERPROFILE", isolated.path())
        .env("XDG_CONFIG_HOME", isolated.path())
        .env("XDG_STATE_HOME", isolated.path())
        .timeout(std::time::Duration::from_secs(10))
        .assert()
        .success()
        .stdout(predicates::str::contains("1 passed"));
    true
}
