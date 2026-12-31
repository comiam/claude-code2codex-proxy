#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

#[test]
fn installer_help_and_invalid_arguments_do_not_start_installation() {
    let installer = Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/install.sh");
    for (args, exit) in [
        (&["-h"][..], 0),
        (&["--help"][..], 0),
        (&["--unknown"][..], 2),
        (&["--help", "extra"][..], 2),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let stub_dir = dir.path().join("bin");
        fs::create_dir(&stub_dir).unwrap();
        let probe = dir.path().join("install-started");
        let install_dir = dir.path().join("install");
        for command in ["uname", "curl", "wget", "tar", "sudo"] {
            let stub = stub_dir.join(command);
            fs::write(&stub, b"#!/bin/sh\n: > \"$INSTALL_PROBE\"\nexit 86\n").unwrap();
            fs::set_permissions(stub, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let path = std::env::var_os("PATH").unwrap_or_default();
        let path =
            std::env::join_paths(std::iter::once(stub_dir).chain(std::env::split_paths(&path)))
                .unwrap();
        let output = Command::new("bash")
            .arg(&installer)
            .args(args)
            .env_clear()
            .env("HOME", dir.path())
            .env("PATH", path)
            .env("CLAUDE_CODE_PROXY_INSTALL_DIR", &install_dir)
            .env("INSTALL_PROBE", &probe)
            .output()
            .unwrap();

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(exit), "{args:?}: {stderr}");
        assert!(!probe.exists(), "{args:?} started installation");
        assert!(!install_dir.exists(), "{args:?} created a destination");
        if exit == 0 {
            assert!(stdout.contains("Usage:"), "{stdout}");
            assert!(stdout.contains("CLAUDE_CODE_PROXY_VERSION"), "{stdout}");
            assert!(stderr.is_empty(), "{stderr}");
        } else {
            assert!(stderr.contains("Usage:"), "{stderr}");
        }
    }
}
