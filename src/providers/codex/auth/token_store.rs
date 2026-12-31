use serde::{Deserialize, Serialize};

use crate::auth::{AuthStorage, AuthUpdate, Keychain, KeychainFileAuthStore, SystemKeychain};
use crate::paths;

pub const KEYCHAIN_SERVICE: &str = "claude-code-proxy.codex";
pub const KEYCHAIN_ACCOUNT: &str = "auth";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoredAuth {
    pub access: String,
    pub refresh: String,
    pub expires: u64,
    #[serde(
        default,
        rename = "accountId",
        alias = "account_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub account_id: Option<String>,
}

pub struct CodexTokenStore<S: AuthStorage<StoredAuth>> {
    store: Result<S, paths::InvalidConfigDir>,
}

impl<S: AuthStorage<StoredAuth>> CodexTokenStore<S> {
    pub fn new(store: S) -> Self {
        Self { store: Ok(store) }
    }

    fn checked_store(&self) -> anyhow::Result<&S> {
        self.store.as_ref().map_err(|error| (*error).into())
    }

    pub(in crate::providers::codex) fn validate_profile(&self) -> anyhow::Result<()> {
        self.checked_store().map(|_| ())
    }

    pub fn load_auth(&self) -> Result<Option<StoredAuth>, anyhow::Error> {
        self.checked_store()?.load()
    }

    pub(super) async fn load_auth_async(&self) -> Result<Option<StoredAuth>, anyhow::Error> {
        self.checked_store()?.load_async().await
    }

    pub fn save_auth(&self, value: StoredAuth) -> Result<(), anyhow::Error> {
        self.checked_store()?.save(value)
    }

    pub fn clear_auth(&self) -> Result<(), anyhow::Error> {
        self.checked_store()?.clear()
    }

    pub(super) async fn replace_if_current(
        &self,
        expected: &StoredAuth,
        next: Option<StoredAuth>,
    ) -> anyhow::Result<AuthUpdate<StoredAuth>> {
        self.checked_store()?
            .replace_if_unchanged(expected, next)
            .await
    }

    /// Returns an empty string if no usable profile path could be selected.
    pub fn auth_path(&self) -> String {
        self.store
            .as_ref()
            .map(AuthStorage::path)
            .unwrap_or_default()
    }
}

impl<K: Keychain> CodexTokenStore<KeychainFileAuthStore<StoredAuth, K>> {
    pub(crate) fn load_auth_with_path(&self) -> anyhow::Result<Option<(StoredAuth, &str)>> {
        self.checked_store()?.load_with_path()
    }

    pub(super) fn save_auth_with_path(&self, value: StoredAuth) -> anyhow::Result<&str> {
        self.checked_store()?.save_with_path(value)
    }
}

pub type DefaultCodexAuthStore = KeychainFileAuthStore<StoredAuth, SystemKeychain>;

pub fn file_store() -> CodexTokenStore<DefaultCodexAuthStore> {
    let (dirs, config_dir) = crate::config::config_profile();
    let primary = config_dir.join("codex").join("auth.json");
    let Some(primary) = primary.to_str() else {
        return CodexTokenStore {
            store: Err(paths::InvalidConfigDir),
        };
    };
    let explicit_profile = dirs.env.contains_key("CCP_CONFIG_DIR");
    let legacy = if explicit_profile {
        primary.to_owned()
    } else {
        paths::legacy_config_dir(&dirs)
            .join("codex/auth.json")
            .to_string_lossy()
            .into_owned()
    };
    let store = KeychainFileAuthStore::new(
        primary.to_owned(),
        legacy,
        KEYCHAIN_SERVICE,
        KEYCHAIN_ACCOUNT,
        cfg!(target_os = "macos") && !explicit_profile,
        SystemKeychain,
    )
    .with_blocking_keychain_reader(|service, account| SystemKeychain.read(service, account));
    CodexTokenStore::new(store)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::InMemoryAuthStore;
    use serde_json::json;

    #[test]
    fn stored_auth_reads_account_id_alias() {
        let auth: StoredAuth = serde_json::from_value(json!({
            "access": "a",
            "refresh": "r",
            "expires": 123,
            "accountId": "acct"
        }))
        .unwrap();
        assert_eq!(auth.account_id.as_deref(), Some("acct"));
    }

    #[test]
    fn stored_auth_writes_account_id_key() {
        let auth = StoredAuth {
            access: "a".into(),
            refresh: "r".into(),
            expires: 4102444800000,
            account_id: Some("acct_1".into()),
        };
        let value = serde_json::to_value(auth).unwrap();
        assert_eq!(value["accountId"], "acct_1");
        assert!(value.get("account_id").is_none());
    }

    #[test]
    fn stored_auth_roundtrip() {
        let store = CodexTokenStore::new(InMemoryAuthStore::new());
        let auth = StoredAuth {
            access: "token".into(),
            refresh: "refresh".into(),
            expires: 9999999999999,
            account_id: Some("acct_1".into()),
        };
        store.save_auth(auth.clone()).unwrap();
        let loaded = store.load_auth().unwrap().unwrap();
        assert_eq!(loaded.access, "token");
        assert_eq!(loaded.account_id.as_deref(), Some("acct_1"));
    }
}
