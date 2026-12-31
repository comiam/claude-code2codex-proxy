use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::sync::LazyLock;
#[cfg(test)]
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use super::super::client::ProxyEnvironment;
use super::constants::{CLIENT_ID, ISSUER, REFRESH_MARGIN_MS};
use super::jwt::{TokenResponse, extract_account_id, validate_token_response};
use super::token_store::{CodexTokenStore, StoredAuth};
use crate::auth::{AuthStorage, AuthUpdate, Keychain, KeychainFileAuthStore};

const REFRESH_HTTP_TIMEOUT: Duration = Duration::from_secs(30);
// Allow the existing network budget plus time to commit the result locally.
const REFRESH_DEADLINE: Duration = Duration::from_secs(60);

static CODEX_REFRESH_LOCK: LazyLock<Arc<AsyncMutex<()>>> =
    LazyLock::new(|| Arc::new(AsyncMutex::new(())));

#[derive(Clone, Copy)]
enum RefreshReason<'a> {
    Expiring(&'a StoredAuth),
    RejectedAccess(&'a str),
    RejectedAuth(&'a StoredAuth),
}

impl<'a> RefreshReason<'a> {
    fn original(self) -> Option<&'a StoredAuth> {
        match self {
            Self::Expiring(original) | Self::RejectedAuth(original) => Some(original),
            Self::RejectedAccess(_) => None,
        }
    }
}

fn known_account(auth: &StoredAuth) -> Option<&str> {
    auth.account_id
        .as_deref()
        .filter(|id| !id.trim().is_empty())
}

fn ensure_same_login(original: &StoredAuth, current: &StoredAuth) -> anyhow::Result<()> {
    if original == current
        || known_account(original).is_some_and(|id| Some(id) == known_account(current))
    {
        return Ok(());
    }
    anyhow::bail!("Codex login changed while the request was in progress; start a new request")
}

type AuthFingerprint = [u8; 32];

fn auth_fingerprint(auth: &StoredAuth) -> AuthFingerprint {
    // Frame the exact record fields; even None and Some("") are distinct.
    let mut hash = Sha256::new();
    hash.update(auth.expires.to_be_bytes());
    for token in [&auth.access, &auth.refresh] {
        hash.update(token.len().to_be_bytes());
        hash.update(token.as_bytes());
    }
    if let Some(id) = &auth.account_id {
        hash.update([1]);
        hash.update(id.as_bytes());
    } else {
        hash.update([0]);
    }
    hash.finalize().into()
}

#[derive(Default, PartialEq, Eq)]
enum ObservedAuth {
    #[default]
    Unobserved,
    Missing,
    Present(AuthFingerprint),
}

impl ObservedAuth {
    fn from_record(record: Option<&StoredAuth>) -> Self {
        record.map_or(Self::Missing, |auth| Self::Present(auth_fingerprint(auth)))
    }
}

#[derive(Default)]
struct AuthLineage {
    mutation_epoch: u64,
    observation_epoch: u64,
    head: ObservedAuth,
    // At most two predecessors of the exact head, never old raw credentials.
    rotation: Option<UnidentifiedRotation>,
}

struct UnidentifiedRotation {
    previous: AuthFingerprint,
    older: Option<AuthFingerprint>,
}

impl UnidentifiedRotation {
    fn contains_predecessor(&self, auth: &StoredAuth) -> bool {
        let fingerprint = auth_fingerprint(auth);
        self.previous == fingerprint || self.older == Some(fingerprint)
    }

    fn matches_overlapping_cas(&self, head: &ObservedAuth, mutations: u64) -> bool {
        // `older` is carried only from the immediately preceding CAS.
        matches!(head, ObservedAuth::Present(fingerprint)
            if self.previous == *fingerprint || (mutations > 1 && self.older == Some(*fingerprint)))
    }
}

pub struct CodexAuthManager<S: AuthStorage<StoredAuth>> {
    pub store: CodexTokenStore<S>,
    #[cfg(test)]
    test_auth: Arc<Mutex<Option<StoredAuth>>>,
    refresh_lock: Arc<AsyncMutex<()>>,
    lineage: AsyncMutex<AuthLineage>,
    refresh_client: anyhow::Result<reqwest::Client>,
    token_endpoint: String,
}

impl<S: AuthStorage<StoredAuth>> CodexAuthManager<S> {
    pub fn new(store: CodexTokenStore<S>) -> Self {
        let refresh_client = ProxyEnvironment::try_from_env().and_then(|proxy| {
            Ok(proxy
                .apply(
                    reqwest::Client::builder()
                        .connect_timeout(Duration::from_secs(15))
                        .timeout(REFRESH_HTTP_TIMEOUT),
                )
                .build()?)
        });
        Self::new_with_client(store, format!("{ISSUER}/oauth/token"), refresh_client)
    }

    fn new_with_client(
        store: CodexTokenStore<S>,
        token_endpoint: String,
        refresh_client: anyhow::Result<reqwest::Client>,
    ) -> Self {
        Self {
            store,
            #[cfg(test)]
            test_auth: Arc::new(Mutex::new(None)),
            refresh_lock: CODEX_REFRESH_LOCK.clone(),
            lineage: AsyncMutex::new(AuthLineage::default()),
            refresh_client,
            token_endpoint,
        }
    }

    #[cfg(test)]
    pub(in crate::providers::codex) fn with_test_issuer(
        store: CodexTokenStore<S>,
        endpoint: String,
    ) -> Self {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        Self::new_with_client(store, endpoint, Ok(client))
    }

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    /// Borrowed API for callers that own the wait. The proxy uses the shared
    /// entry points below so dropping a request cannot cancel an exchange.
    pub async fn get_auth(&self) -> Result<StoredAuth, anyhow::Error> {
        let stored = self.require_login(None).await?;
        if Self::is_fresh(&stored) {
            return Ok(stored);
        }
        self.refresh(RefreshReason::Expiring(&stored)).await
    }

    async fn require_login(&self, original: Option<&StoredAuth>) -> anyhow::Result<StoredAuth> {
        self.load_auth(original).await?.ok_or_else(|| {
            anyhow::anyhow!("Not authenticated. Run: claude-code-proxy codex auth login")
        })
    }

    fn is_fresh(auth: &StoredAuth) -> bool {
        auth.expires > Self::now_ms() + REFRESH_MARGIN_MS
    }

    pub async fn force_refresh(&self, rejected_access: &str) -> Result<StoredAuth, anyhow::Error> {
        self.refresh(RefreshReason::RejectedAccess(rejected_access))
            .await
    }

    #[cfg(test)]
    pub(in crate::providers::codex) async fn force_refresh_for(
        &self,
        original: &StoredAuth,
    ) -> anyhow::Result<StoredAuth> {
        self.refresh(RefreshReason::RejectedAuth(original)).await
    }

    pub(in crate::providers::codex) async fn current_auth_for_retry(
        &self,
        original: &StoredAuth,
    ) -> anyhow::Result<StoredAuth> {
        let current = self.require_login(None).await?;
        ensure_same_login(original, &current)?;
        Ok(current)
    }

    async fn load_auth(&self, original: Option<&StoredAuth>) -> anyhow::Result<Option<StoredAuth>> {
        for _ in 0..3 {
            // Reads may block off-worker. Do not let one delay other readers,
            // or let its late snapshot overwrite a newer observation or CAS.
            let (mutation_epoch, observation_epoch) = {
                let lineage = self.lineage.lock().await;
                (lineage.mutation_epoch, lineage.observation_epoch)
            };
            // An I/O error prevents this request from using auth; it does not
            // prove that the profile was cleared or switched.
            let loaded = self.read_auth().await?;
            let current = loaded.as_ref();
            let head = ObservedAuth::from_record(current);
            let mut lineage = self.lineage.lock().await;
            let mutations = lineage.mutation_epoch.wrapping_sub(mutation_epoch);
            if mutations != 0 {
                // Always recheck after CAS. The current head and the exact
                // predecessors from overlapping CASes are compatible with
                // a normal rotation; any other snapshot retires the proof.
                if lineage.head != head
                    && !lineage
                        .rotation
                        .as_ref()
                        .is_some_and(|rotation| rotation.matches_overlapping_cas(&head, mutations))
                {
                    lineage.rotation = None;
                }
                continue;
            }
            // An unchanged observation still invalidates a concurrent,
            // different snapshot: the profile can return to the same value.
            if lineage.observation_epoch != observation_epoch && lineage.head != head {
                // Do not install an out-of-order snapshot, but its different
                // record still disproves uninterrupted credential lineage.
                lineage.rotation = None;
                continue;
            }
            lineage.observation_epoch = lineage.observation_epoch.wrapping_add(1);
            if lineage.head != head {
                lineage.head = head;
                lineage.rotation = None;
            }
            if let (Some(original), Some(current)) = (original, current)
                && !(known_account(original).is_none()
                    && lineage
                        .rotation
                        .as_ref()
                        .is_some_and(|rotation| rotation.contains_predecessor(original)))
            {
                ensure_same_login(original, current)?;
            }
            return Ok(loaded);
        }
        anyhow::bail!(
            "Codex auth changed repeatedly while reading the profile; start a new request"
        )
    }

    async fn read_auth(&self) -> anyhow::Result<Option<StoredAuth>> {
        #[cfg(test)]
        if let Some(auth) = self
            .test_auth
            .lock()
            .map_err(|e| anyhow::anyhow!("{e}"))?
            .clone()
        {
            return Ok(Some(auth));
        }

        self.store.load_auth_async().await
    }

    async fn refresh(&self, reason: RefreshReason<'_>) -> Result<StoredAuth, anyhow::Error> {
        let (_refresh_guard, current, needs_exchange) = self.refresh_target(reason).await?;
        if !needs_exchange {
            return Ok(current);
        }
        self.refresh_now(&current, reason.original().is_some())
            .await
    }

    async fn refresh_target(
        &self,
        reason: RefreshReason<'_>,
    ) -> anyhow::Result<(OwnedMutexGuard<()>, StoredAuth, bool)> {
        // Reload after claiming single-flight: a waiting caller may no longer
        // need to exchange tokens. An initial refresh and a retry both stay
        // bound to the credential snapshot that caused this refresh.
        let guard = Arc::clone(&self.refresh_lock).lock_owned().await;
        let current = self
            .load_auth(reason.original())
            .await?
            .ok_or_else(|| anyhow::anyhow!("Not authenticated"))?;
        let needs_exchange = match reason {
            RefreshReason::Expiring(_) => !Self::is_fresh(&current),
            RefreshReason::RejectedAccess(access) => current.access == access,
            RefreshReason::RejectedAuth(original) => current.access == original.access,
        };
        Ok((guard, current, needs_exchange))
    }

    fn superseded_refresh(
        current: &StoredAuth,
        latest: Option<StoredAuth>,
        bound: bool,
    ) -> anyhow::Result<StoredAuth> {
        let latest =
            latest.ok_or_else(|| anyhow::anyhow!("Codex login was cleared while refreshing"))?;
        if bound {
            ensure_same_login(current, &latest)?;
        }
        Ok(latest)
    }

    async fn commit_refresh(
        &self,
        current: &StoredAuth,
        next: Option<&StoredAuth>,
    ) -> anyhow::Result<AuthUpdate<StoredAuth>> {
        let mut lineage = self.lineage.lock().await;
        // Clear, conflict, error, or interrupted CAS leaves no rotation proof.
        // Bump before awaiting so even an interrupted CAS invalidates reads.
        lineage.mutation_epoch = lineage.mutation_epoch.wrapping_add(1);
        let previous_lineage = lineage.rotation.take();
        let outcome = self
            .store
            .replace_if_current(current, next.cloned())
            .await?;
        let latest = match &outcome {
            AuthUpdate::Applied => next,
            AuthUpdate::Changed(latest) => latest.as_ref(),
        };
        let previous_head = std::mem::replace(&mut lineage.head, ObservedAuth::from_record(latest));
        if let (AuthUpdate::Applied, Some(next)) = (&outcome, next)
            && known_account(current).is_none()
            && known_account(next).is_none()
        {
            let previous = auth_fingerprint(current);
            let older = previous_lineage
                .filter(|_| previous_head == ObservedAuth::Present(previous))
                .map(|rotation| rotation.previous);
            lineage.rotation = Some(UnidentifiedRotation { previous, older });
        }
        Ok(outcome)
    }

    async fn refresh_now(&self, current: &StoredAuth, bound: bool) -> anyhow::Result<StoredAuth> {
        if current.refresh.is_empty() {
            anyhow::bail!("No refresh token stored; re-authenticate");
        }

        let form = [
            ("client_id", CLIENT_ID.to_string()),
            ("grant_type", "refresh_token".to_string()),
            ("refresh_token", current.refresh.clone()),
        ];

        let resp = self
            .refresh_client
            .as_ref()
            .map_err(|error| anyhow::anyhow!("{error}"))?
            .post(&self.token_endpoint)
            .form(&form)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("refresh network error: {e}"))?;

        let status = resp.status().as_u16();
        if status == 401 || status == 403 {
            if let AuthUpdate::Changed(latest) = self.commit_refresh(current, None).await? {
                return Self::superseded_refresh(current, latest, bound);
            }
            let err_msg = resp
                .text()
                .await
                .unwrap_or_else(|_| "Token refresh unauthorized".to_string());
            anyhow::bail!("{err_msg}");
        }

        if !resp.status().is_success() {
            anyhow::bail!("Token refresh failed: {status}");
        }

        let tokens: TokenResponse = resp
            .json()
            .await
            .map_err(|e| anyhow::anyhow!("failed to parse token response: {e}"))?;
        validate_token_response(&tokens)?;
        let account_id = extract_account_id(&tokens)
            .filter(|id| !id.trim().is_empty())
            .or_else(|| current.account_id.clone());
        let expires = Self::now_ms() + (tokens.expires_in.unwrap_or(3600) * 1000);
        let next = StoredAuth {
            access: tokens.access_token,
            refresh: tokens.refresh_token,
            expires,
            account_id,
        };
        // An issuer response can rotate a credential, but it cannot change
        // an established account for this refresh or replace it in storage.
        if let (Some(before), Some(after)) = (known_account(current), known_account(&next))
            && before != after
        {
            anyhow::bail!("Codex refresh returned a different account; start a new request");
        }
        match self.commit_refresh(current, Some(&next)).await? {
            AuthUpdate::Applied => Ok(next),
            AuthUpdate::Changed(latest) => Self::superseded_refresh(current, latest, bound),
        }
    }

    pub fn persist_initial_tokens(
        &self,
        tokens: &TokenResponse,
    ) -> Result<StoredAuth, anyhow::Error> {
        let auth = Self::initial_auth(tokens)?;
        self.store.save_auth(auth.clone())?;
        Ok(auth)
    }

    fn initial_auth(tokens: &TokenResponse) -> anyhow::Result<StoredAuth> {
        validate_token_response(tokens)?;
        let account_id = extract_account_id(tokens);
        let expires = Self::now_ms() + (tokens.expires_in.unwrap_or(3600) * 1000);
        Ok(StoredAuth {
            access: tokens.access_token.clone(),
            refresh: tokens.refresh_token.clone(),
            expires,
            account_id,
        })
    }

    #[cfg(test)]
    pub fn set_test_auth(&self, auth: StoredAuth) {
        if let Ok(mut guard) = self.test_auth.lock() {
            *guard = Some(auth);
        }
    }
}

impl<K: Keychain> CodexAuthManager<KeychainFileAuthStore<StoredAuth, K>> {
    pub(in crate::providers::codex) fn persist_initial_tokens_with_path(
        &self,
        tokens: &TokenResponse,
    ) -> anyhow::Result<(StoredAuth, &str)> {
        let saved = Self::initial_auth(tokens)?;
        let path = self.store.save_auth_with_path(saved.clone())?;
        Ok((saved, path))
    }
}

impl<S: AuthStorage<StoredAuth> + 'static> CodexAuthManager<S> {
    pub(in crate::providers::codex) async fn get_auth_shared(
        self: &Arc<Self>,
    ) -> anyhow::Result<StoredAuth> {
        self.auth_for_snapshot_shared(self.require_login(None).await?)
            .await
    }

    pub(in crate::providers::codex) async fn get_auth_for_shared(
        self: &Arc<Self>,
        original: &StoredAuth,
    ) -> anyhow::Result<StoredAuth> {
        let current = self.require_login(Some(original)).await?;
        self.auth_for_snapshot_shared(current).await
    }

    async fn auth_for_snapshot_shared(
        self: &Arc<Self>,
        stored: StoredAuth,
    ) -> anyhow::Result<StoredAuth> {
        if Self::is_fresh(&stored) {
            return Ok(stored);
        }
        self.refresh_shared(RefreshReason::Expiring(&stored)).await
    }

    pub(in crate::providers::codex) async fn force_refresh_for_shared(
        self: &Arc<Self>,
        original: &StoredAuth,
    ) -> anyhow::Result<StoredAuth> {
        self.refresh_shared(RefreshReason::RejectedAuth(original))
            .await
    }

    async fn refresh_shared(
        self: &Arc<Self>,
        reason: RefreshReason<'_>,
    ) -> anyhow::Result<StoredAuth> {
        // Cancellation while waiting for single-flight starts no refresh.
        let (refresh_guard, current, needs_exchange) = self.refresh_target(reason).await?;
        if !needs_exchange {
            return Ok(current);
        }

        // The worker owns just the credentials and the single-flight guard,
        // not the transport, request history, or any continuation. Dropping
        // this JoinHandle ends the caller's wait, not the exchange or its CAS.
        let worker = Arc::clone(self);
        let bound = reason.original().is_some();
        tokio::spawn(async move {
            let _guard = refresh_guard;
            tokio::time::timeout(REFRESH_DEADLINE, worker.refresh_now(&current, bound))
                .await
                .map_err(|_| anyhow::anyhow!("Timed out completing Codex credential refresh"))?
        })
        .await?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::InMemoryAuthStore;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    fn test_store() -> CodexTokenStore<InMemoryAuthStore<StoredAuth>> {
        CodexTokenStore::new(InMemoryAuthStore::new())
    }

    #[test]
    fn initial_login_receipt_identifies_the_write_not_the_effective_read() {
        use crate::auth::{Keychain, KeychainFileAuthStore, write_atomically};
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

        struct FakeKeychain {
            writable: bool,
            value: Arc<Mutex<Option<String>>>,
        }
        impl Keychain for FakeKeychain {
            fn read(&self, _: &str, _: &str) -> anyhow::Result<Option<String>> {
                Ok(self.value.lock().unwrap().clone())
            }
            fn write(&self, _: &str, _: &str, value: &str) -> anyhow::Result<()> {
                anyhow::ensure!(self.writable, "read-only fake keychain");
                *self.value.lock().unwrap() = Some(value.to_owned());
                Ok(())
            }
            fn delete(&self, _: &str, _: &str) -> anyhow::Result<()> {
                *self.value.lock().unwrap() = None;
                Ok(())
            }
        }

        let claims = URL_SAFE_NO_PAD.encode(br#"{"chatgpt_account_id":"saved-account"}"#);
        let tokens = TokenResponse {
            id_token: Some(format!("fixture.{claims}.fixture")),
            access_token: "synthetic access".into(),
            refresh_token: "synthetic refresh".into(),
            expires_in: Some(3600),
        };
        let shadowing = StoredAuth {
            access: "synthetic old access".into(),
            refresh: "synthetic old refresh".into(),
            expires: 0,
            account_id: Some("shadowing-account".into()),
        };
        for writable in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let primary = temp.path().join("auth.json").to_string_lossy().into_owned();
            write_atomically(&primary, &shadowing).unwrap();
            let value = Arc::new(Mutex::new(None));
            let manager = CodexAuthManager::new(CodexTokenStore::new(KeychainFileAuthStore::new(
                primary.clone(),
                primary.clone(),
                "svc",
                "acct",
                true,
                FakeKeychain {
                    writable,
                    value: value.clone(),
                },
            )));

            let (saved, location) = manager.persist_initial_tokens_with_path(&tokens).unwrap();
            assert_eq!(saved.account_id.as_deref(), Some("saved-account"));
            let (effective, effective_location) =
                manager.store.load_auth_with_path().unwrap().unwrap();
            assert_eq!(effective_location, primary);
            let keychain_record = value.lock().unwrap();
            if writable {
                assert_eq!(effective, shadowing);
                assert_eq!(location, "macOS Keychain");
                assert_eq!(
                    serde_json::from_str::<StoredAuth>(keychain_record.as_deref().unwrap())
                        .unwrap(),
                    saved
                );
            } else {
                assert_eq!(effective, saved);
                assert_eq!(location, primary);
                assert!(keychain_record.is_none());
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn contended_legacy_load_keeps_runtime_responsive() {
        use crate::auth::{
            FileAuthStore, KeychainFileAuthStore, StubKeychain, on_auth_lock_contention,
        };
        use std::{fs::File, sync::mpsc};
        use tokio::sync::oneshot;

        for retry in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let primary = tmp
                .path()
                .join("xdg/auth.json")
                .to_string_lossy()
                .into_owned();
            let legacy = tmp
                .path()
                .join("home/auth.json")
                .to_string_lossy()
                .into_owned();
            let writer = FileAuthStore::new(legacy.clone(), legacy.clone());
            let original = StoredAuth {
                access: "synthetic-access".into(),
                refresh: "synthetic-refresh".into(),
                expires: u64::MAX,
                account_id: Some("synthetic-account".into()),
            };
            writer.save(original.clone()).unwrap();
            let held_lock = File::options()
                .read(true)
                .write(true)
                .open(format!("{legacy}.lock"))
                .unwrap();
            held_lock.lock().unwrap();
            let manager = CodexAuthManager::new(CodexTokenStore::new(KeychainFileAuthStore::new(
                primary,
                legacy,
                "synthetic-service",
                "synthetic-account",
                false,
                StubKeychain,
            )));
            let (entered_tx, entered_rx) = oneshot::channel();
            let (start_tx, start_rx) = mpsc::channel();
            let (progress_tx, progress_rx) = mpsc::channel();
            on_auth_lock_contention(move || {
                start_tx.send(()).unwrap();
                entered_tx.send(()).unwrap();
            });
            // Release even when the regression blocks the only runtime worker.
            let lock_owner = thread::spawn(move || {
                start_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                let worker_progressed = progress_rx.recv_timeout(Duration::from_secs(1)).is_ok();
                drop(held_lock);
                worker_progressed
            });
            let load = async {
                if retry {
                    manager.current_auth_for_retry(&original).await
                } else {
                    manager.get_auth().await
                }
            };
            let independent_work = async {
                entered_rx.await.unwrap();
                let _ = progress_tx.send(());
            };
            let (auth, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(load, independent_work)
            })
            .await
            .unwrap();
            assert_eq!(auth.unwrap(), original);
            assert!(
                lock_owner.join().unwrap(),
                "legacy lock blocked the Tokio worker (retry: {retry})"
            );
        }
    }

    #[tokio::test]
    async fn get_auth_returns_stored() {
        let store = test_store();
        let auth = StoredAuth {
            access: "test_access".into(),
            refresh: "test_refresh".into(),
            expires: 9999999999999,
            account_id: Some("acct_1".into()),
        };
        store.save_auth(auth.clone()).unwrap();
        let manager = CodexAuthManager::new(store);
        let result = manager.get_auth().await.unwrap();
        assert_eq!(result.access, "test_access");
        assert_eq!(result.account_id.as_deref(), Some("acct_1"));
    }

    #[tokio::test]
    async fn get_auth_fails_when_no_auth() {
        let store = test_store();
        let manager = CodexAuthManager::new(store);
        assert!(manager.get_auth().await.is_err());
        assert!(
            manager
                .get_auth()
                .await
                .unwrap_err()
                .to_string()
                .contains("Not authenticated")
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_expired_auth_refreshes_once() {
        assert_concurrent_expired_auth_refreshes_once(Some("acct_1"), false).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_expired_unidentified_auth_refreshes_once() {
        assert_concurrent_expired_auth_refreshes_once(None, true).await;
    }

    async fn assert_concurrent_expired_auth_refreshes_once(account_id: Option<&str>, shared: bool) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let refreshes = Arc::new(AtomicUsize::new(0));
        let server_refreshes = refreshes.clone();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 4096];
            let read = stream.read(&mut request).unwrap();
            assert!(read > 0);
            assert!(String::from_utf8_lossy(&request[..read]).contains("refresh_token=stale"));
            server_refreshes.fetch_add(1, Ordering::SeqCst);

            let body = br#"{"access_token":"rotated","refresh_token":"rotated-refresh","expires_in":3600}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
            stream.write_all(body).unwrap();
        });

        let store = test_store();
        store
            .save_auth(StoredAuth {
                access: "expired".into(),
                refresh: "stale".into(),
                expires: 0,
                account_id: account_id.map(str::to_owned),
            })
            .unwrap();
        let manager = Arc::new(CodexAuthManager::with_test_issuer(
            store,
            format!("http://{addr}/oauth/token"),
        ));
        let (first, second) = if shared {
            tokio::join!(manager.get_auth(), manager.get_auth_shared())
        } else {
            tokio::join!(manager.get_auth(), manager.get_auth())
        };
        let results = [first.unwrap(), second.unwrap()];
        server.join().unwrap();

        assert_eq!(refreshes.load(Ordering::SeqCst), 1);
        assert!(results.iter().all(|auth| auth.access == "rotated"));
        assert!(results.iter().all(|auth| auth.refresh == "rotated-refresh"));
        assert!(
            results
                .iter()
                .all(|auth| auth.account_id.as_deref() == account_id)
        );
    }

    type FixtureManager = CodexAuthManager<InMemoryAuthStore<StoredAuth>>;

    async fn rotation_fixture(
        account_id: Option<&str>,
    ) -> (Arc<FixtureManager>, tokio::net::TcpListener, StoredAuth) {
        let store = test_store();
        let original = StoredAuth {
            access: "initial-access".into(),
            refresh: "initial-refresh".into(),
            expires: u64::MAX,
            account_id: account_id.map(str::to_owned),
        };
        store.save_auth(original.clone()).unwrap();
        let issuer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let manager = Arc::new(CodexAuthManager::with_test_issuer(
            store,
            format!("http://{}/token", issuer.local_addr().unwrap()),
        ));
        (manager, issuer, original)
    }

    async fn rotate_fixture(
        manager: &Arc<FixtureManager>,
        issuer: &tokio::net::TcpListener,
        current: &StoredAuth,
        label: &str,
        before_reply: impl FnOnce(),
    ) -> anyhow::Result<StoredAuth> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let serve = async {
            let (mut peer, _) = issuer.accept().await.unwrap();
            let expected = format!("refresh_token={}", current.refresh);
            let mut request = vec![];
            while !request
                .windows(expected.len())
                .any(|part| part == expected.as_bytes())
            {
                assert_ne!(peer.read_buf(&mut request).await.unwrap(), 0);
            }
            before_reply();
            let body = serde_json::json!({
                "access_token": format!("{label}-access"),
                "refresh_token": format!("{label}-refresh"),
                "expires_in": 3600,
            })
            .to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            peer.write_all(response.as_bytes()).await.unwrap();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(manager.force_refresh_for_shared(current), serve)
        })
        .await
        .unwrap();
        result
    }

    #[tokio::test]
    async fn account_boundary_linked_review_tracks_two_unidentified_rotations() {
        for account_id in [None, Some(""), Some(" \t")] {
            let (manager, issuer, original) = rotation_fixture(account_id).await;
            let first = rotate_fixture(&manager, &issuer, &original, "first", || {})
                .await
                .unwrap();
            assert_eq!(manager.get_auth_for_shared(&original).await.unwrap(), first);
            let second = rotate_fixture(&manager, &issuer, &first, "second", || {})
                .await
                .unwrap();
            assert_eq!(
                manager.get_auth_for_shared(&original).await.unwrap(),
                second
            );
            assert_eq!(second.account_id.as_deref(), account_id);
            assert!(manager.current_auth_for_retry(&original).await.is_err());

            let third = rotate_fixture(&manager, &issuer, &second, "third", || {})
                .await
                .unwrap();
            assert_eq!(manager.get_auth_for_shared(&first).await.unwrap(), third);
            assert!(manager.get_auth_for_shared(&original).await.is_err());
        }
    }

    #[tokio::test]
    async fn account_boundary_unidentified_rotation_stops_at_store_discontinuity() {
        for (logout, during_exchange) in [(true, false), (false, false), (false, true)] {
            let (manager, issuer, original) = rotation_fixture(Some("")).await;
            let first = rotate_fixture(&manager, &issuer, &original, "first", || {})
                .await
                .unwrap();
            let replacement = StoredAuth {
                access: "replacement-access".into(),
                refresh: "replacement-refresh".into(),
                expires: u64::MAX,
                account_id: original.account_id.clone(),
            };
            if logout {
                manager.store.clear_auth().unwrap();
                assert!(manager.get_auth_for_shared(&original).await.is_err());
                manager.store.save_auth(replacement.clone()).unwrap();
            } else if during_exchange {
                let result = rotate_fixture(&manager, &issuer, &first, "uncommitted", || {
                    manager.store.save_auth(replacement.clone()).unwrap();
                })
                .await;
                assert!(result.unwrap_err().to_string().contains("login changed"));
            } else {
                manager.store.save_auth(replacement.clone()).unwrap();
                assert!(manager.get_auth_for_shared(&original).await.is_err());
            }

            // Observing a discontinuity (including a losing CAS) retires the
            // proof even if the store subsequently returns the previous head.
            assert_eq!(
                manager.store.load_auth().unwrap(),
                Some(replacement.clone())
            );
            manager.store.save_auth(first).unwrap();
            assert!(manager.get_auth_for_shared(&original).await.is_err());
            manager.store.save_auth(replacement.clone()).unwrap();
            assert!(manager.get_auth_for_shared(&original).await.is_err());
            let next = rotate_fixture(&manager, &issuer, &replacement, "other", || {})
                .await
                .unwrap();
            assert_eq!(
                manager.get_auth_for_shared(&replacement).await.unwrap(),
                next
            );
            assert!(manager.get_auth_for_shared(&original).await.is_err());
        }
    }

    #[derive(Clone, Default)]
    struct PausedAuthStore {
        backing: InMemoryAuthStore<StoredAuth>,
        pause: Arc<Mutex<Option<tokio::sync::oneshot::Receiver<()>>>>,
        before_snapshot: Arc<Mutex<Option<tokio::sync::oneshot::Receiver<()>>>>,
        fail_read: Arc<std::sync::atomic::AtomicBool>,
    }

    impl PausedAuthStore {
        fn pause_next_read(&self) -> tokio::sync::oneshot::Sender<()> {
            let (resume, paused) = tokio::sync::oneshot::channel();
            assert!(self.pause.lock().unwrap().replace(paused).is_none());
            resume
        }

        fn pause_before_next_snapshot(&self) -> tokio::sync::oneshot::Sender<()> {
            let (resume, paused) = tokio::sync::oneshot::channel();
            assert!(
                self.before_snapshot
                    .lock()
                    .unwrap()
                    .replace(paused)
                    .is_none()
            );
            resume
        }
    }

    impl AuthStorage<StoredAuth> for PausedAuthStore {
        fn load(&self) -> anyhow::Result<Option<StoredAuth>> {
            self.backing.load()
        }

        fn load_async(&self) -> crate::auth::AuthLoadFuture<'_, StoredAuth> {
            Box::pin(async move {
                if self.fail_read.swap(false, Ordering::SeqCst) {
                    anyhow::bail!("temporary fixture read failure");
                }
                let before_snapshot = self.before_snapshot.lock().unwrap().take();
                if let Some(before_snapshot) = before_snapshot {
                    before_snapshot.await?;
                }
                let snapshot = self.load();
                let paused = self.pause.lock().unwrap().take();
                if let Some(paused) = paused {
                    paused.await?;
                }
                snapshot
            })
        }

        fn save(&self, auth: StoredAuth) -> anyhow::Result<()> {
            self.backing.save(auth)
        }

        fn clear(&self) -> anyhow::Result<()> {
            self.backing.clear()
        }

        fn path(&self) -> String {
            self.backing.path()
        }

        fn replace_if_unchanged<'a>(
            &'a self,
            expected: &'a StoredAuth,
            next: Option<StoredAuth>,
        ) -> crate::auth::AuthUpdateFuture<'a, StoredAuth>
        where
            StoredAuth: 'a,
        {
            self.backing.replace_if_unchanged(expected, next)
        }
    }

    fn snapshot_fixture(label: &str, account_id: Option<&str>) -> StoredAuth {
        StoredAuth {
            access: format!("{label}-access"),
            refresh: format!("{label}-refresh"),
            expires: u64::MAX,
            account_id: account_id.map(str::to_owned),
        }
    }

    #[tokio::test]
    async fn account_boundary_outstanding_auth_read_rechecks_committed_rotation() {
        let original = snapshot_fixture("initial", None);
        let first = snapshot_fixture("first", None);
        let second = snapshot_fixture("second", None);
        let third = snapshot_fixture("third", None);
        for additional_rotation in [false, true] {
            let store = PausedAuthStore::default();
            store.save(original.clone()).unwrap();
            let manager = Arc::new(CodexAuthManager::with_test_issuer(
                CodexTokenStore::new(store.clone()),
                "http://127.0.0.1:1/should-not-be-called".into(),
            ));
            assert!(matches!(
                manager
                    .commit_refresh(&original, Some(&first))
                    .await
                    .unwrap(),
                AuthUpdate::Applied
            ));

            let earlier = if additional_rotation {
                &first
            } else {
                &original
            };
            let resume = store.pause_next_read();
            let read = manager.get_auth_for_shared(earlier);
            tokio::pin!(read);
            assert!(futures_util::poll!(&mut read).is_pending());
            assert!(
                store.pause.lock().unwrap().is_none(),
                "snapshot not yet captured"
            );
            let latest = tokio::time::timeout(Duration::from_secs(3), async {
                assert!(matches!(
                    manager.commit_refresh(&first, Some(&second)).await.unwrap(),
                    AuthUpdate::Applied
                ));
                if additional_rotation {
                    assert!(matches!(
                        manager.commit_refresh(&second, Some(&third)).await.unwrap(),
                        AuthUpdate::Applied
                    ));
                    &third
                } else {
                    &second
                }
            })
            .await
            .expect("CAS must complete while a stale read is outstanding");
            resume.send(()).unwrap();
            assert_eq!(&read.await.unwrap(), latest);
            assert_eq!(&manager.get_auth_for_shared(earlier).await.unwrap(), latest);
            if additional_rotation {
                assert!(manager.get_auth_for_shared(&original).await.is_err());
            }
        }
    }

    #[tokio::test]
    async fn account_boundary_outstanding_auth_read_retires_rotation_after_discontinuity() {
        let original = snapshot_fixture("initial", None);
        let first = snapshot_fixture("first", None);
        let second = snapshot_fixture("second", None);
        for (discontinuity, snapshot) in [
            ("missing profile", None),
            ("other profile", Some(snapshot_fixture("other", None))),
            ("restored predecessor", Some(original.clone())),
        ] {
            let store = PausedAuthStore::default();
            store.save(original.clone()).unwrap();
            let manager = Arc::new(CodexAuthManager::with_test_issuer(
                CodexTokenStore::new(store.clone()),
                "http://127.0.0.1:1/should-not-be-called".into(),
            ));
            assert!(matches!(
                manager
                    .commit_refresh(&original, Some(&first))
                    .await
                    .unwrap(),
                AuthUpdate::Applied
            ));
            assert_eq!(manager.get_auth_for_shared(&original).await.unwrap(), first);

            if let Some(record) = &snapshot {
                store.save(record.clone()).unwrap();
            } else {
                store.clear().unwrap();
            }
            let resume = store.pause_next_read();
            let read = manager.get_auth_for_shared(&original);
            tokio::pin!(read);
            assert!(futures_util::poll!(&mut read).is_pending());
            assert!(
                store.pause.lock().unwrap().is_none(),
                "snapshot not yet captured"
            );

            store.save(first.clone()).unwrap();
            let commit = tokio::time::timeout(
                Duration::from_secs(3),
                manager.commit_refresh(&first, Some(&second)),
            )
            .await
            .expect("CAS must complete while a stale read is outstanding")
            .unwrap();
            assert!(matches!(commit, AuthUpdate::Applied));
            resume.send(()).unwrap();
            assert!(
                matches!(read.await, Err(error) if error.to_string().contains("login changed")),
                "{discontinuity} must retire inherited rotation proof"
            );
            assert!(manager.get_auth_for_shared(&original).await.is_err());
            assert_eq!(manager.get_auth_shared().await.unwrap(), second);
            assert_eq!(store.load().unwrap(), Some(second.clone()));
        }
    }

    #[tokio::test]
    async fn account_boundary_unidentified_rotation_does_not_authorize_known_head() {
        let store = test_store();
        let original = snapshot_fixture("initial", None);
        let identified = snapshot_fixture("identified", Some("fixture-account"));
        store.save_auth(original.clone()).unwrap();
        let manager = Arc::new(CodexAuthManager::new(store));
        assert!(matches!(
            manager
                .commit_refresh(&original, Some(&identified))
                .await
                .unwrap(),
            AuthUpdate::Applied
        ));
        assert!(manager.get_auth_for_shared(&original).await.is_err());
        assert_eq!(manager.get_auth_shared().await.unwrap(), identified);
    }

    #[tokio::test]
    async fn account_boundary_outstanding_auth_read_rechecks_observed_login_or_logout() {
        let original = snapshot_fixture("initial", Some("initial-account"));
        let other = snapshot_fixture("other", Some("other-account"));
        for replacement in [Some(other), None] {
            let store = PausedAuthStore::default();
            store.save(original.clone()).unwrap();
            let manager = Arc::new(CodexAuthManager::new(CodexTokenStore::new(store.clone())));
            assert_eq!(manager.get_auth_shared().await.unwrap(), original);

            let resume = store.pause_next_read();
            let read = manager.get_auth_for_shared(&original);
            tokio::pin!(read);
            assert!(futures_util::poll!(&mut read).is_pending());
            assert!(
                store.pause.lock().unwrap().is_none(),
                "snapshot not yet captured"
            );
            if let Some(current) = &replacement {
                store.save(current.clone()).unwrap();
            } else {
                store.clear().unwrap();
            }
            let observed = tokio::time::timeout(Duration::from_secs(3), manager.load_auth(None))
                .await
                .expect("profile change must be observable while a stale read is outstanding")
                .unwrap();
            assert_eq!(observed, replacement);
            resume.send(()).unwrap();
            let error = read.await.unwrap_err().to_string();
            assert!(error.contains(if replacement.is_some() {
                "login changed"
            } else {
                "Not authenticated"
            }));
        }
    }

    #[tokio::test]
    async fn account_boundary_observed_logout_invalidates_an_older_read() {
        for already_missing in [false, true] {
            let store = PausedAuthStore::default();
            let original = snapshot_fixture("initial", Some("initial-account"));
            let manager = Arc::new(CodexAuthManager::new(CodexTokenStore::new(store.clone())));
            if already_missing {
                assert!(manager.load_auth(None).await.unwrap().is_none());
            }
            store.save(original).unwrap();

            let resume = store.pause_next_read();
            let read = manager.get_auth_shared();
            tokio::pin!(read);
            assert!(futures_util::poll!(&mut read).is_pending());
            assert!(store.pause.lock().unwrap().is_none());
            store.clear().unwrap();
            assert!(manager.load_auth(None).await.unwrap().is_none());
            resume.send(()).unwrap();
            assert!(
                read.await
                    .unwrap_err()
                    .to_string()
                    .contains("Not authenticated")
            );
        }
    }

    #[tokio::test]
    async fn account_boundary_reobserved_login_invalidates_an_intermediate_read() {
        let store = PausedAuthStore::default();
        let original = snapshot_fixture("initial", Some("initial-account"));
        let intermediate = snapshot_fixture("intermediate", Some("other-account"));
        let manager = Arc::new(CodexAuthManager::new(CodexTokenStore::new(store.clone())));
        store.save(original.clone()).unwrap();
        assert_eq!(manager.get_auth_shared().await.unwrap(), original);
        store.save(intermediate).unwrap();

        let resume = store.pause_next_read();
        let read = manager.get_auth_shared();
        tokio::pin!(read);
        assert!(futures_util::poll!(&mut read).is_pending());
        assert!(store.pause.lock().unwrap().is_none());
        store.save(original.clone()).unwrap();
        assert_eq!(manager.get_auth_shared().await.unwrap(), original);
        resume.send(()).unwrap();
        assert_eq!(read.await.unwrap(), original);
    }

    #[tokio::test]
    async fn account_boundary_observations_do_not_rely_on_read_start_order() {
        let store = PausedAuthStore::default();
        let original = snapshot_fixture("initial", Some("initial-account"));
        let intermediate = snapshot_fixture("intermediate", Some("other-account"));
        let manager = Arc::new(CodexAuthManager::new(CodexTokenStore::new(store.clone())));
        store.save(original.clone()).unwrap();
        assert_eq!(manager.get_auth_shared().await.unwrap(), original);

        let before = store.pause_before_next_snapshot();
        let first = manager.get_auth_shared();
        tokio::pin!(first);
        assert!(futures_util::poll!(&mut first).is_pending());
        store.save(intermediate).unwrap();
        let after = store.pause_next_read();
        let second = manager.get_auth_shared();
        tokio::pin!(second);
        assert!(futures_util::poll!(&mut second).is_pending());
        store.save(original.clone()).unwrap();
        before.send(()).unwrap();
        assert_eq!(first.await.unwrap(), original);
        after.send(()).unwrap();
        assert_eq!(second.await.unwrap(), original);
    }

    #[tokio::test]
    async fn account_boundary_matching_reads_share_the_observed_head_without_rereading() {
        let store = PausedAuthStore::default();
        let original = snapshot_fixture("initial", Some("initial-account"));
        let manager = Arc::new(CodexAuthManager::new(CodexTokenStore::new(store.clone())));
        store.save(original.clone()).unwrap();
        let resume = store.pause_next_read();
        let read = manager.get_auth_shared();
        tokio::pin!(read);
        assert!(futures_util::poll!(&mut read).is_pending());
        assert_eq!(manager.get_auth_shared().await.unwrap(), original);
        store.fail_read.store(true, Ordering::SeqCst);
        resume.send(()).unwrap();
        assert_eq!(read.await.unwrap(), original);
        assert!(store.fail_read.load(Ordering::SeqCst), "unnecessary reread");
    }

    #[tokio::test]
    async fn account_boundary_discarded_snapshot_retires_rotation_evidence() {
        let store = PausedAuthStore::default();
        let original = snapshot_fixture("initial", None);
        let rotated = snapshot_fixture("rotated", None);
        let manager = Arc::new(CodexAuthManager::new(CodexTokenStore::new(store.clone())));
        store.save(original.clone()).unwrap();
        assert!(matches!(
            manager
                .commit_refresh(&original, Some(&rotated))
                .await
                .unwrap(),
            AuthUpdate::Applied
        ));
        assert_eq!(
            manager.get_auth_for_shared(&original).await.unwrap(),
            rotated
        );

        store.save(snapshot_fixture("other", None)).unwrap();
        let resume = store.pause_next_read();
        let read = manager.get_auth_for_shared(&original);
        tokio::pin!(read);
        assert!(futures_util::poll!(&mut read).is_pending());
        store.save(rotated.clone()).unwrap();
        assert_eq!(manager.get_auth_shared().await.unwrap(), rotated);
        resume.send(()).unwrap();
        assert!(
            read.await
                .unwrap_err()
                .to_string()
                .contains("login changed")
        );
        assert!(manager.get_auth_for_shared(&original).await.is_err());
    }

    #[tokio::test]
    async fn account_boundary_temporary_read_error_does_not_invalidate_rotation() {
        let store = PausedAuthStore::default();
        let original = snapshot_fixture("initial", None);
        let rotated = snapshot_fixture("rotated", None);
        store.save(original.clone()).unwrap();
        let manager = Arc::new(CodexAuthManager::new(CodexTokenStore::new(store.clone())));
        assert!(matches!(
            manager
                .commit_refresh(&original, Some(&rotated))
                .await
                .unwrap(),
            AuthUpdate::Applied
        ));
        store.fail_read.store(true, Ordering::SeqCst);
        let failure = manager.get_auth_for_shared(&original).await.unwrap_err();
        assert!(
            failure
                .to_string()
                .contains("temporary fixture read failure")
        );
        assert_eq!(
            manager.get_auth_for_shared(&original).await.unwrap(),
            rotated
        );
    }

    #[tokio::test]
    async fn stale_401_reuses_already_rotated_auth() {
        let store = test_store();
        store
            .save_auth(StoredAuth {
                access: "rotated".into(),
                refresh: "rotated-refresh".into(),
                expires: u64::MAX,
                account_id: Some("acct_1".into()),
            })
            .unwrap();
        let manager = CodexAuthManager::with_test_issuer(
            store,
            "http://127.0.0.1:1/should-not-be-called".into(),
        );

        let auth = manager.force_refresh("rejected").await.unwrap();
        assert_eq!(auth.access, "rotated");
        assert_eq!(auth.refresh, "rotated-refresh");
    }

    #[tokio::test]
    async fn unauthorized_refresh_preserves_changed_refresh_token() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let backing = InMemoryAuthStore::new();
        let server_backing = backing.clone();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 4096];
            assert!(stream.read(&mut request).unwrap() > 0);
            server_backing
                .save(StoredAuth {
                    access: "same-access".into(),
                    refresh: "replacement-refresh".into(),
                    expires: u64::MAX,
                    account_id: Some("acct_1".into()),
                })
                .unwrap();
            let body = b"rejected refresh token";
            let response = format!(
                "HTTP/1.1 401 Unauthorized\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
            stream.write_all(body).unwrap();
        });

        let store = CodexTokenStore::new(backing);
        store
            .save_auth(StoredAuth {
                access: "same-access".into(),
                refresh: "rejected-refresh".into(),
                expires: 0,
                account_id: Some("acct_1".into()),
            })
            .unwrap();
        let manager =
            CodexAuthManager::with_test_issuer(store, format!("http://{addr}/oauth/token"));

        let auth = manager.get_auth().await.unwrap();
        server.join().unwrap();
        assert_eq!(auth.access, "same-access");
        assert_eq!(auth.refresh, "replacement-refresh");
        assert_eq!(manager.store.load_auth().unwrap(), Some(auth));
    }

    #[tokio::test]
    async fn durable_rotation_and_logout_are_observed_by_shared_manager() {
        let store = test_store();
        store
            .save_auth(StoredAuth {
                access: "first".into(),
                refresh: "first-refresh".into(),
                expires: u64::MAX,
                account_id: Some("acct_1".into()),
            })
            .unwrap();
        let manager = CodexAuthManager::new(store);
        assert_eq!(manager.get_auth().await.unwrap().access, "first");

        manager
            .store
            .save_auth(StoredAuth {
                access: "rotated".into(),
                refresh: "rotated-refresh".into(),
                expires: u64::MAX,
                account_id: Some("acct_2".into()),
            })
            .unwrap();
        let rotated = manager.get_auth().await.unwrap();
        assert_eq!(rotated.access, "rotated");
        assert_eq!(rotated.account_id.as_deref(), Some("acct_2"));

        manager.store.clear_auth().unwrap();
        assert!(manager.get_auth().await.is_err());
    }

    #[tokio::test]
    async fn account_boundary_initial_refresh_waiter_stays_with_its_snapshot() {
        for (shared, account_id) in [(false, Some("first")), (true, Some("first")), (true, None)] {
            let store = test_store();
            let original = StoredAuth {
                access: "first-access".into(),
                refresh: "first-refresh".into(),
                expires: 0,
                account_id: account_id.map(str::to_owned),
            };
            store.save_auth(original).unwrap();
            let issuer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let manager = Arc::new(CodexAuthManager::with_test_issuer(
                store,
                format!("http://{}/token", issuer.local_addr().unwrap()),
            ));
            let guard = manager.refresh_lock.lock().await;
            let get = async {
                if shared {
                    manager.get_auth_shared().await
                } else {
                    manager.get_auth().await
                }
            };
            tokio::pin!(get);
            // The in-memory load is ready immediately; this poll reaches the owned lock.
            assert!(futures_util::poll!(&mut get).is_pending());
            let replacement = StoredAuth {
                access: "second-access".into(),
                refresh: "second-refresh".into(),
                expires: u64::MAX,
                account_id: Some("second".into()),
            };
            manager.store.save_auth(replacement.clone()).unwrap();
            drop(guard);
            assert!(get.await.unwrap_err().to_string().contains("login changed"));
            assert_eq!(manager.get_auth_shared().await.unwrap(), replacement);
        }
    }

    #[derive(Clone, Copy)]
    enum RefreshEntry {
        Rejected,
        InitialBorrowed,
        InitialShared,
    }

    #[tokio::test]
    async fn account_boundary_initial_refresh_result_stays_with_its_snapshot() {
        for entry in [RefreshEntry::InitialBorrowed, RefreshEntry::InitialShared] {
            refresh_after_profile_change(200, false, entry).await;
        }
    }

    async fn refresh_after_profile_change(status: u16, clear: bool, entry: RefreshEntry) {
        use crate::auth::{KeychainFileAuthStore, SystemKeychain};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::sync::oneshot;

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("selected/auth.json");
        let path = path.to_str().unwrap();
        let profile = || {
            CodexTokenStore::new(KeychainFileAuthStore::new(
                path.into(),
                path.into(),
                "synthetic-service",
                "synthetic-account",
                false,
                SystemKeychain,
            ))
        };
        let other_path = tmp.path().join("other/auth.json");
        let other_lock = tmp.path().join("other/auth.json.lock");
        std::fs::create_dir_all(other_path.parent().unwrap()).unwrap();
        std::fs::write(&other_path, b"other-profile").unwrap();
        std::fs::write(&other_lock, b"other-lock").unwrap();

        let original = StoredAuth {
            access: "initial-access".into(),
            refresh: "initial-refresh".into(),
            expires: 0,
            account_id: Some("first-account".into()),
        };
        let replacement = StoredAuth {
            access: "new-login-access".into(),
            refresh: "new-login-refresh".into(),
            expires: u64::MAX,
            account_id: Some("second-account".into()),
        };
        profile().save_auth(original.clone()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (sent, received) = oneshot::channel();
        let (resume, paused) = oneshot::channel();
        let issuer = tokio::spawn(async move {
            let (mut peer, _) = listener.accept().await.unwrap();
            let mut request = vec![];
            while !request
                .windows(b"refresh_token=initial-refresh".len())
                .any(|part| part == b"refresh_token=initial-refresh")
            {
                assert_ne!(peer.read_buf(&mut request).await.unwrap(), 0);
            }
            sent.send(()).unwrap();
            paused.await.unwrap();
            let body = if status == 200 {
                r#"{"access_token":"late-access","refresh_token":"late-refresh","expires_in":3600}"#
            } else {
                "synthetic unauthorized response"
            };
            let response = format!(
                "HTTP/1.1 {status} Fixture\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            peer.write_all(response.as_bytes()).await.unwrap();
        });
        let manager = Arc::new(CodexAuthManager::with_test_issuer(
            profile(),
            format!("http://{addr}/oauth/token"),
        ));
        let get = async {
            match entry {
                RefreshEntry::Rejected => manager.force_refresh_for(&original).await,
                RefreshEntry::InitialBorrowed => manager.get_auth().await,
                RefreshEntry::InitialShared => manager.get_auth_shared().await,
            }
        };
        let competing_store = profile();
        let change_profile = async {
            received.await.unwrap();
            if clear {
                competing_store.clear_auth().unwrap();
            } else {
                competing_store.save_auth(replacement.clone()).unwrap();
            }
            resume.send(()).unwrap();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(get, change_profile)
        })
        .await
        .expect("refresh and ordinary profile update must not block each other over I/O");
        issuer.await.unwrap();
        let expected = (!clear).then_some(replacement);
        assert_eq!(
            profile().load_auth().unwrap(),
            expected,
            "late {status} must not change the profile"
        );
        assert!(
            result.is_err(),
            "late {status} must not authorize the old request"
        );
        assert_eq!(std::fs::read(other_path).unwrap(), b"other-profile");
        assert_eq!(std::fs::read(other_lock).unwrap(), b"other-lock");
    }

    #[tokio::test]
    async fn late_refresh_success_preserves_concurrent_login() {
        refresh_after_profile_change(200, false, RefreshEntry::Rejected).await;
    }

    #[tokio::test]
    async fn late_refresh_success_preserves_concurrent_logout() {
        refresh_after_profile_change(200, true, RefreshEntry::Rejected).await;
    }

    #[tokio::test]
    async fn late_refresh_denial_preserves_concurrent_login() {
        refresh_after_profile_change(401, false, RefreshEntry::Rejected).await;
    }

    #[tokio::test]
    async fn late_refresh_denial_preserves_concurrent_logout() {
        refresh_after_profile_change(403, true, RefreshEntry::Rejected).await;
    }
}
