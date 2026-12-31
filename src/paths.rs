use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct DirResolverEnv {
    pub platform: String,
    pub env: HashMap<String, String>,
    pub home: String,
}

impl Default for DirResolverEnv {
    fn default() -> Self {
        crate::config::captured_dir_resolver()
            .unwrap_or_else(|| Self::from_process_env(crate::config::collect_unicode_env()))
    }
}

impl DirResolverEnv {
    pub(crate) fn from_process_env(env: HashMap<String, String>) -> Self {
        Self {
            platform: std::env::consts::OS.into(),
            env,
            home: std::env::var("HOME")
                .or_else(|_| std::env::var("USERPROFILE"))
                .unwrap_or_else(|_| "/".to_string()),
        }
    }

    pub(crate) fn from_env(env: HashMap<String, String>) -> Self {
        let home = env
            .get("HOME")
            .or_else(|| env.get("USERPROFILE"))
            .cloned()
            .unwrap_or_else(|| "/".to_string());
        Self {
            platform: std::env::consts::OS.into(),
            env,
            home,
        }
    }
}

/// Resolve a profile from the supplied textual environment. For process paths,
/// use [`config_dir`], which also preserves an explicit non-Unicode override.
pub fn resolve_config_dir(deps: &DirResolverEnv) -> PathBuf {
    if let Some(override_dir) = deps.env.get("CCP_CONFIG_DIR") {
        return Path::new(override_dir).to_path_buf();
    }

    if deps.platform == "win32" {
        let appdata = deps
            .env
            .get("APPDATA")
            .cloned()
            .unwrap_or_else(|| format!("{}\\AppData\\Roaming", deps.home));
        return join_with_sep(&appdata, &["claude-code-proxy"], true);
    }

    if deps.platform == "darwin" {
        return join_with_sep(&deps.home, &[".config", "claude-code-proxy"], false);
    }

    match deps
        .env
        .get("XDG_CONFIG_HOME")
        .filter(|base| !base.is_empty())
    {
        Some(base) => join_with_sep(base, &["claude-code-proxy"], false),
        None => join_with_sep(&deps.home, &[".config", "claude-code-proxy"], false),
    }
}

pub fn resolve_state_dir(deps: &DirResolverEnv) -> PathBuf {
    if deps.platform == "win32" {
        let local = deps
            .env
            .get("LOCALAPPDATA")
            .cloned()
            .unwrap_or_else(|| format!("{}\\AppData\\Local", deps.home));
        return join_with_sep(&local, &["claude-code-proxy"], true);
    }

    match deps
        .env
        .get("XDG_STATE_HOME")
        .filter(|base| !base.is_empty())
    {
        Some(base) => join_with_sep(base, &["claude-code-proxy"], false),
        None => join_with_sep(&deps.home, &[".local", "state", "claude-code-proxy"], false),
    }
}

pub fn legacy_config_dir(deps: &DirResolverEnv) -> PathBuf {
    join_with_sep(&deps.home, &[".config", "claude-code-proxy"], false)
}

/// The selected path, including an explicit non-Unicode override. Call
/// [`validate_config_dir`] before using the profile for I/O.
pub fn config_dir() -> PathBuf {
    crate::config::config_profile().1
}

#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("CCP_CONFIG_DIR is not valid UTF-8")]
pub(crate) struct InvalidConfigDir;

pub fn validate_config_dir() -> anyhow::Result<()> {
    config_dir().to_str().ok_or(InvalidConfigDir)?;
    Ok(())
}

pub fn state_dir() -> PathBuf {
    resolve_state_dir(&DirResolverEnv::default())
}

pub fn codex_auth_file(deps: &DirResolverEnv) -> PathBuf {
    resolve_config_dir(deps).join("codex").join("auth.json")
}

pub fn log_file() -> PathBuf {
    resolve_state_dir(&DirResolverEnv::default()).join("proxy.log")
}

pub fn provider_auth_file(provider: &str) -> PathBuf {
    config_dir().join(provider).join("auth.json")
}

pub fn provider_legacy_auth_file(provider: &str) -> PathBuf {
    let deps = DirResolverEnv::default();
    legacy_config_dir(&deps).join(provider).join("auth.json")
}

fn join_with_sep(base: &str, parts: &[&str], win32: bool) -> PathBuf {
    let sep = '/';
    let _ = win32;
    let mut out = String::new();
    for part in std::iter::once(base).chain(parts.iter().copied()) {
        if !out.is_empty() && !out.ends_with(sep) {
            out.push(sep);
        }
        out.push_str(part);
    }
    Path::new(&out).to_path_buf()
}

pub fn resolve_config_dir_for_env(
    platform: &str,
    home: &str,
    env: &HashMap<String, String>,
) -> PathBuf {
    resolve_config_dir(&DirResolverEnv {
        platform: platform.to_string(),
        env: env.clone(),
        home: home.to_string(),
    })
}

pub fn resolve_state_dir_for_env(
    platform: &str,
    home: &str,
    env: &HashMap<String, String>,
) -> PathBuf {
    resolve_state_dir(&DirResolverEnv {
        platform: platform.to_string(),
        env: env.clone(),
        home: home.to_string(),
    })
}
