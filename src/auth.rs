use anyhow::Result;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::to_string_pretty;
use std::fs::{self, File};
use std::future::Future;
use std::io::{self, Write};
use std::marker::PhantomData;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::{Duration, Instant};

/// Result of attempting to update the same credential record that was read.
#[doc(hidden)]
pub enum AuthUpdate<T> {
    Applied,
    Changed(Option<T>),
}

#[doc(hidden)]
pub type AuthLoadFuture<'a, T> = Pin<Box<dyn Future<Output = Result<Option<T>>> + Send + 'a>>;

#[doc(hidden)]
pub type AuthUpdateFuture<'a, T> = Pin<Box<dyn Future<Output = Result<AuthUpdate<T>>> + Send + 'a>>;

pub trait AuthStorage<T>: Send + Sync
where
    T: Serialize + DeserializeOwned + Send + Sync + Clone,
{
    fn load(&self) -> Result<Option<T>>;
    fn save(&self, value: T) -> Result<()>;
    fn clear(&self) -> Result<()>;
    fn path(&self) -> String;

    /// Async callers must not block a runtime worker on built-in profile locks.
    #[doc(hidden)]
    fn load_async(&self) -> AuthLoadFuture<'_, T> {
        Box::pin(async move { self.load() })
    }

    /// Built-in stores synchronize this comparison and mutation with save/clear.
    /// A custom store shared by independent writers should override the default.
    #[doc(hidden)]
    fn replace_if_unchanged<'a>(
        &'a self,
        expected: &'a T,
        next: Option<T>,
    ) -> AuthUpdateFuture<'a, T>
    where
        T: PartialEq + 'a,
    {
        Box::pin(async move {
            match self.load()? {
                Some(current) if &current == expected => {
                    match next {
                        Some(value) => self.save(value)?,
                        None => self.clear()?,
                    }
                    Ok(AuthUpdate::Applied)
                }
                current => Ok(AuthUpdate::Changed(current)),
            }
        })
    }
}

pub trait Keychain: Send + Sync {
    fn read(&self, service: &str, account: &str) -> Result<Option<String>>;
    fn write(&self, service: &str, account: &str, value: &str) -> Result<()>;
    fn delete(&self, service: &str, account: &str) -> Result<()>;
}

#[derive(Default)]
pub struct StubKeychain;

impl Keychain for StubKeychain {
    fn read(&self, _service: &str, _account: &str) -> Result<Option<String>> {
        Ok(None)
    }

    fn write(&self, _service: &str, _account: &str, _value: &str) -> Result<()> {
        Ok(())
    }

    fn delete(&self, _service: &str, _account: &str) -> Result<()> {
        Ok(())
    }
}

#[derive(Default, Clone, Copy)]
pub struct SystemKeychain;

#[cfg(target_os = "macos")]
impl Keychain for SystemKeychain {
    fn read(&self, service: &str, account: &str) -> Result<Option<String>> {
        let output = run_security(&["find-generic-password", "-s", service, "-a", account, "-w"])?;
        if output.status.success() {
            let mut raw = String::from_utf8(output.stdout)
                .map_err(|err| anyhow::anyhow!("Keychain value is not valid UTF-8: {err}"))?;
            trim_one_trailing_newline(&mut raw);
            return Ok(Some(raw));
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        if stderr.contains("could not be found") || stderr.contains("specified item could not") {
            return Ok(None);
        }
        Err(anyhow::anyhow!("Keychain read failed: {}", stderr.trim()))
    }

    fn write(&self, _service: &str, _account: &str, _value: &str) -> Result<()> {
        anyhow::bail!("Keychain write is not available through non-interactive compatibility mode")
    }

    fn delete(&self, service: &str, account: &str) -> Result<()> {
        let output = run_security(&["delete-generic-password", "-s", service, "-a", account])?;
        if output.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        if stderr.contains("could not be found") || stderr.contains("specified item could not") {
            return Ok(());
        }
        Err(anyhow::anyhow!("Keychain delete failed: {}", stderr.trim()))
    }
}

#[cfg(target_os = "macos")]
fn run_security(args: &[&str]) -> Result<std::process::Output> {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let mut child = Command::new("/usr/bin/security")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| anyhow::anyhow!("Failed to start /usr/bin/security: {err}"))?;
    let start = Instant::now();
    loop {
        if child
            .try_wait()
            .map_err(|err| anyhow::anyhow!("Failed waiting for /usr/bin/security: {err}"))?
            .is_some()
        {
            return child.wait_with_output().map_err(|err| {
                anyhow::anyhow!("Failed collecting /usr/bin/security output: {err}")
            });
        }
        if start.elapsed() >= Duration::from_secs(10) {
            let _ = child.kill();
            let _ = child.wait();
            anyhow::bail!("Timed out reading macOS Keychain");
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[cfg(target_os = "macos")]
fn trim_one_trailing_newline(value: &mut String) {
    if value.ends_with('\n') {
        value.pop();
        if value.ends_with('\r') {
            value.pop();
        }
    }
}

#[cfg(not(target_os = "macos"))]
impl Keychain for SystemKeychain {
    fn read(&self, _service: &str, _account: &str) -> Result<Option<String>> {
        Ok(None)
    }

    fn write(&self, _service: &str, _account: &str, _value: &str) -> Result<()> {
        anyhow::bail!("Keychain storage is not available on this platform")
    }

    fn delete(&self, _service: &str, _account: &str) -> Result<()> {
        Ok(())
    }
}

// Keep the lock file in place: deleting it would let other writers acquire a
// lock on a different file while the old inode was still locked.
fn open_auth_lock(path: &Path) -> Result<File> {
    let dir = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("invalid auth path"))?;
    if !dir.as_os_str().is_empty() && !dir.is_dir() {
        fs::create_dir_all(dir)?;
        set_mode(dir, 0o700);
    }
    let mut options = fs::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    Ok(options.open(path)?)
}

const AUTH_LOCK_WAIT: Duration = Duration::from_secs(15);
const AUTH_LOCK_RETRY: Duration = Duration::from_millis(20);

fn lock_auth_file(path: &Path) -> Result<File> {
    let lock = open_auth_lock(path)?;
    wait_for_auth_lock_until(&lock, Instant::now() + AUTH_LOCK_WAIT)?;
    Ok(lock)
}

fn wait_for_auth_lock_until(lock: &File, deadline: Instant) -> io::Result<()> {
    loop {
        match lock.try_lock() {
            Ok(()) => return Ok(()),
            Err(std::fs::TryLockError::WouldBlock) => {
                #[cfg(test)]
                signal_auth_lock_contention();
            }
            Err(std::fs::TryLockError::Error(err)) => return Err(err),
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Timed out acquiring auth profile locks",
            ));
        }
        std::thread::sleep(remaining.min(AUTH_LOCK_RETRY));
    }
}

#[cfg(test)]
thread_local! {
    static LOCK_CONTENTION_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
pub(crate) fn on_auth_lock_contention(hook: impl FnOnce() + 'static) {
    LOCK_CONTENTION_HOOK.with(|slot| assert!(slot.replace(Some(Box::new(hook))).is_none()));
}

#[cfg(test)]
fn signal_auth_lock_contention() {
    if let Some(hook) = LOCK_CONTENTION_HOOK.with(|slot| slot.take()) {
        hook();
    }
}

fn auth_lock_path(record: &str) -> PathBuf {
    let mut path = std::ffi::OsString::from(record);
    path.push(".lock");
    PathBuf::from(path)
}

fn open_auth_record_locks(primary: &str, legacy: Option<&str>) -> Result<Vec<File>> {
    let mut files = Vec::new();
    for record in [Some(primary), legacy.filter(|path| *path != primary)]
        .into_iter()
        .flatten()
    {
        let path = auth_lock_path(record);
        let file = open_auth_lock(&path)?;
        files.push((fs::canonicalize(path)?, file));
    }
    // Sort resolved paths so the same directory entry has a single lock,
    // even when a store reaches it via a different parent path or role.
    files.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    files.dedup_by(|(left, _), (right, _)| left == right);
    Ok(files.into_iter().map(|(_, file)| file).collect())
}

async fn lock_auth_records_async(primary: String, legacy: Option<String>) -> Result<Vec<File>> {
    use std::fs::TryLockError;

    // Never block a runtime thread (or strand a blocking worker) waiting for
    // another process. A cancelled waiter releases any locks already acquired.
    tokio::time::timeout(AUTH_LOCK_WAIT, async {
        let locks = tokio::task::spawn_blocking(move || {
            open_auth_record_locks(&primary, legacy.as_deref())
        })
        .await??;
        loop {
            let mut acquired = 0;
            for lock in &locks {
                match lock.try_lock() {
                    Ok(()) => acquired += 1,
                    Err(TryLockError::WouldBlock) => {
                        #[cfg(test)]
                        signal_auth_lock_contention();
                        break;
                    }
                    Err(TryLockError::Error(err)) => return Err(err.into()),
                }
            }
            if acquired == locks.len() {
                return Ok(locks);
            }
            // A synchronous load can run on this runtime, so do not keep
            // a partial set locked across the async wait.
            for lock in locks[..acquired].iter().rev() {
                lock.unlock()?;
            }
            tokio::time::sleep(AUTH_LOCK_RETRY).await;
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("Timed out acquiring auth profile locks"))?
}

fn replace_auth<T: PartialEq>(
    expected: &T,
    next: Option<T>,
    current: Option<T>,
    save: impl FnOnce(T) -> Result<()>,
    clear: impl FnOnce() -> Result<()>,
) -> Result<AuthUpdate<T>> {
    if current.as_ref() != Some(expected) {
        return Ok(AuthUpdate::Changed(current));
    }
    match next {
        Some(value) => save(value)?,
        None => clear()?,
    }
    Ok(AuthUpdate::Applied)
}

fn auth_entry_exists(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(false)
        }
        Err(err) => Err(err),
    }
}

struct AuthRecordLocks {
    _files: Vec<File>,
    legacy_locked: bool,
}

pub struct FileAuthStore<T>
where
    T: Serialize + DeserializeOwned + Send + Sync + Clone,
{
    file: String,
    legacy_file: String,
    _marker: std::marker::PhantomData<T>,
}

impl<T> FileAuthStore<T>
where
    T: Serialize + DeserializeOwned + Send + Sync + Clone,
{
    pub fn new(file: String, legacy_file: String) -> Self {
        Self {
            file,
            legacy_file,
            _marker: Default::default(),
        }
    }

    fn lock_path(&self) -> PathBuf {
        auth_lock_path(&self.file)
    }

    fn lock_records(&self, legacy_locked: bool, deadline: Instant) -> Result<AuthRecordLocks> {
        let files = open_auth_record_locks(
            &self.file,
            legacy_locked.then_some(self.legacy_file.as_str()),
        )?;
        for lock in &files {
            wait_for_auth_lock_until(lock, deadline)?;
        }
        Ok(AuthRecordLocks {
            _files: files,
            legacy_locked,
        })
    }

    async fn lock_records_async(&self, legacy_locked: bool) -> Result<AuthRecordLocks> {
        let files = lock_auth_records_async(
            self.file.clone(),
            legacy_locked.then(|| self.legacy_file.clone()),
        )
        .await?;
        Ok(AuthRecordLocks {
            _files: files,
            legacy_locked,
        })
    }

    fn legacy_exists(&self) -> io::Result<bool> {
        Ok(self.file != self.legacy_file && auth_entry_exists(Path::new(&self.legacy_file))?)
    }

    fn legacy_cleanup_needs_lock(&self) -> io::Result<bool> {
        // A writer creates the persistent lock before it can commit a legacy
        // login. Check both entries under primary; if neither exists, skip
        // deleting legacy entirely, so a later first login remains intact.
        Ok(self.file != self.legacy_file
            && (self.legacy_exists()? || auth_entry_exists(&auth_lock_path(&self.legacy_file))?))
    }

    fn lock_for_clear(&self) -> Result<AuthRecordLocks> {
        let deadline = Instant::now() + AUTH_LOCK_WAIT;
        let primary = self.lock_records(false, deadline)?;
        if !self.legacy_cleanup_needs_lock()? {
            return Ok(primary);
        }
        drop(primary);
        self.lock_records(true, deadline)
    }

    async fn lock_for_replace(&self, expected: &T, clearing: bool) -> Result<AuthRecordLocks>
    where
        T: PartialEq,
    {
        let primary = self.lock_records_async(false).await?;
        if self.file == self.legacy_file
            || read_auth_record::<T>(&self.file)?.is_some_and(|auth| !clearing || &auth != expected)
            || (clearing && !self.legacy_cleanup_needs_lock()?)
        {
            return Ok(primary);
        }
        // Acquire the pair in canonical order and read the effective record
        // again; nothing from the earlier snapshot authorizes a mutation.
        drop(primary);
        self.lock_records_async(true).await
    }

    fn load_file_record_for_mutation(&self, locks: &AuthRecordLocks) -> Result<Option<(&str, T)>> {
        if let Some(value) = read_auth_record(&self.file)? {
            return Ok(Some((&self.file, value)));
        }
        if !locks.legacy_locked || self.file == self.legacy_file {
            return Ok(None);
        }
        Ok(read_auth_record(&self.legacy_file)?.map(|value| (self.legacy_file.as_str(), value)))
    }

    fn read_record_under_lock(&self, _locks: &AuthRecordLocks) -> Result<Option<(&str, T)>> {
        if let Some(value) = read_primary_auth_record(&self.file)? {
            return Ok(Some((&self.file, value)));
        }
        // Legacy reads remain best-effort after a successful probe and lock.
        Ok(load_auth_file(&self.legacy_file).map(|value| (self.legacy_file.as_str(), value)))
    }

    fn load_readable_file(&self) -> Result<Option<(&str, T)>> {
        if let Some(value) = read_primary_auth_record(&self.file)? {
            return Ok(Some((&self.file, value)));
        }
        if !self.legacy_exists()? {
            return Ok(None);
        }
        let locks = self.lock_records(true, Instant::now() + AUTH_LOCK_WAIT)?;
        self.read_record_under_lock(&locks)
    }

    async fn load_readable_file_async(&self) -> Result<Option<(&str, T)>> {
        if let Some(value) = read_primary_auth_record(&self.file)? {
            return Ok(Some((&self.file, value)));
        }
        if !self.legacy_exists()? {
            return Ok(None);
        }
        let locks = self.lock_records_async(true).await?;
        self.read_record_under_lock(&locks)
    }

    fn save_locked(&self, value: T) -> Result<()> {
        write_atomically(&self.file, &value)
    }

    fn check_legacy_for_conditional_clear(
        &self,
        locks: &AuthRecordLocks,
        expected: &T,
    ) -> Result<()>
    where
        T: PartialEq,
    {
        // Unlike logout, rejecting the effective credential must not erase or
        // expose a different fallback. Compare it before any deletion.
        if locks.legacy_locked
            && self.legacy_exists()?
            && read_auth_record::<T>(&self.legacy_file)?.as_ref() != Some(expected)
        {
            anyhow::bail!("Cannot clear rejected auth: the legacy record does not match");
        }
        Ok(())
    }

    fn clear_locked(&self, locks: &AuthRecordLocks) -> Result<()> {
        let primary = Path::new(&self.file);
        let legacy = if locks.legacy_locked {
            Path::new(&self.legacy_file)
        } else {
            primary
        };
        delete_auth_file(primary, legacy)?;
        Ok(())
    }
}

impl<T> AuthStorage<T> for FileAuthStore<T>
where
    T: Serialize + DeserializeOwned + Send + Sync + Clone,
{
    fn load(&self) -> Result<Option<T>> {
        Ok(self.load_readable_file()?.map(|(_, value)| value))
    }

    fn load_async(&self) -> AuthLoadFuture<'_, T> {
        Box::pin(async move {
            Ok(self
                .load_readable_file_async()
                .await?
                .map(|(_, value)| value))
        })
    }

    fn save(&self, value: T) -> Result<()> {
        let _lock = lock_auth_file(&self.lock_path())?;
        self.save_locked(value)
    }

    fn clear(&self) -> Result<()> {
        let locks = self.lock_for_clear()?;
        self.clear_locked(&locks)
    }

    fn path(&self) -> String {
        self.load_readable_file()
            .ok()
            .flatten()
            .map_or_else(|| self.file.clone(), |(path, _)| path.to_string())
    }

    fn replace_if_unchanged<'a>(
        &'a self,
        expected: &'a T,
        next: Option<T>,
    ) -> AuthUpdateFuture<'a, T>
    where
        T: PartialEq + 'a,
    {
        Box::pin(async move {
            let locks = self.lock_for_replace(expected, next.is_none()).await?;
            replace_auth(
                expected,
                next,
                self.load_file_record_for_mutation(&locks)?
                    .map(|(_, value)| value),
                |value| self.save_locked(value),
                || {
                    self.check_legacy_for_conditional_clear(&locks, expected)?;
                    self.clear_locked(&locks)
                },
            )
        })
    }
}

type BlockingKeychainReader =
    std::sync::Arc<dyn Fn(&str, &str) -> Result<Option<String>> + Send + Sync>;

pub struct KeychainFileAuthStore<T, K = SystemKeychain>
where
    T: Serialize + DeserializeOwned + Send + Sync + Clone,
    K: Keychain,
{
    file_store: FileAuthStore<T>,
    keychain: K,
    service: String,
    account: String,
    use_keychain: bool,
    keychain_path: String,
    blocking_keychain_reader: Option<BlockingKeychainReader>,
    _marker: PhantomData<T>,
}

impl<T, K> KeychainFileAuthStore<T, K>
where
    T: Serialize + DeserializeOwned + Send + Sync + Clone,
    K: Keychain,
{
    pub fn new(
        file: String,
        legacy_file: String,
        service: impl Into<String>,
        account: impl Into<String>,
        use_keychain: bool,
        keychain: K,
    ) -> Self {
        Self {
            file_store: FileAuthStore::new(file, legacy_file),
            keychain,
            service: service.into(),
            account: account.into(),
            use_keychain,
            keychain_path: "macOS Keychain".to_string(),
            blocking_keychain_reader: None,
            _marker: PhantomData,
        }
    }

    pub(crate) fn with_blocking_keychain_reader(
        mut self,
        reader: impl Fn(&str, &str) -> Result<Option<String>> + Send + Sync + 'static,
    ) -> Self {
        if self.use_keychain {
            self.blocking_keychain_reader = Some(std::sync::Arc::new(reader));
        }
        self
    }

    fn decode_keychain(raw: String) -> Result<T> {
        serde_json::from_str::<T>(&raw)
            .map_err(|err| anyhow::anyhow!("Failed to parse Keychain auth JSON: {err}"))
    }

    fn load_keychain(&self) -> Result<Option<T>> {
        if !self.use_keychain {
            return Ok(None);
        }
        self.keychain
            .read(&self.service, &self.account)?
            .map(Self::decode_keychain)
            .transpose()
    }

    pub(crate) fn load_with_path(&self) -> Result<Option<(T, &str)>> {
        if let Some((path, value)) = self.file_store.load_readable_file()? {
            return Ok(Some((value, path)));
        }
        Ok(self
            .load_keychain()?
            .map(|value| (value, self.keychain_path.as_str())))
    }

    /// Location written by this save, which can differ from the effective read source.
    pub(crate) fn save_with_path(&self, value: T) -> Result<&str> {
        let _lock = lock_auth_file(&self.file_store.lock_path())?;
        self.save_locked(value)
    }

    fn save_locked(&self, value: T) -> Result<&str> {
        if self.use_keychain {
            let raw = serde_json::to_string(&value)?;
            if self
                .keychain
                .write(&self.service, &self.account, &raw)
                .is_ok()
            {
                return Ok(&self.keychain_path);
            }
        }
        self.file_store.save_locked(value)?;
        Ok(&self.file_store.file)
    }

    fn clear_locked(&self, locks: &AuthRecordLocks) -> Result<()> {
        if self.use_keychain {
            self.keychain.delete(&self.service, &self.account)?;
        }
        self.file_store.clear_locked(locks)
    }
}

impl<T, K> AuthStorage<T> for KeychainFileAuthStore<T, K>
where
    T: Serialize + DeserializeOwned + Send + Sync + Clone,
    K: Keychain,
{
    fn load(&self) -> Result<Option<T>> {
        Ok(self.load_with_path()?.map(|(value, _)| value))
    }

    fn load_async(&self) -> AuthLoadFuture<'_, T> {
        Box::pin(async move {
            if let Some(parsed) = self.file_store.load_async().await? {
                return Ok(Some(parsed));
            }
            if let Some(reader) = &self.blocking_keychain_reader {
                // Move only the read and its captured profile inputs off-worker.
                // A cancelled caller stops waiting; the read has no follow-up work.
                let (reader, service, account) =
                    (reader.clone(), self.service.clone(), self.account.clone());
                let raw = tokio::task::spawn_blocking(move || reader(&service, &account)).await??;
                return raw.map(Self::decode_keychain).transpose();
            }
            self.load_keychain()
        })
    }

    fn save(&self, value: T) -> Result<()> {
        self.save_with_path(value).map(|_| ())
    }

    fn clear(&self) -> Result<()> {
        let locks = self.file_store.lock_for_clear()?;
        self.clear_locked(&locks)
    }

    fn replace_if_unchanged<'a>(
        &'a self,
        expected: &'a T,
        next: Option<T>,
    ) -> AuthUpdateFuture<'a, T>
    where
        T: PartialEq + 'a,
    {
        Box::pin(async move {
            let locks = self
                .file_store
                .lock_for_replace(expected, next.is_none())
                .await?;
            let (path, current) = match self.file_store.load_file_record_for_mutation(&locks)? {
                Some((path, value)) => (Some(path), Some(value)),
                None => (None, self.load_keychain()?),
            };
            replace_auth(
                expected,
                next,
                current,
                |value| match path {
                    // Rotate the record that load actually reads, without
                    // migrating legacy or changing a shadowed Keychain entry.
                    Some(path) => write_atomically(path, &value),
                    None => self.save_locked(value).map(|_| ()),
                },
                || {
                    self.file_store
                        .check_legacy_for_conditional_clear(&locks, expected)?;
                    if path.is_some()
                        && self
                            .load_keychain()?
                            .is_some_and(|backup| &backup != expected)
                    {
                        anyhow::bail!(
                            "Cannot clear rejected auth: the Keychain record does not match"
                        );
                    }
                    self.clear_locked(&locks)
                },
            )
        })
    }

    fn path(&self) -> String {
        self.load_with_path().ok().flatten().map_or_else(
            || self.file_store.file.clone(),
            |(_, path)| path.to_string(),
        )
    }
}

fn decode_auth_record<T: DeserializeOwned>(raw: &[u8]) -> Option<T> {
    // Validate the entire record, including fields the deserializer skips.
    std::str::from_utf8(raw)
        .ok()
        .and_then(|text| serde_json::from_str(text).ok())
}

fn read_primary_auth_record<T: DeserializeOwned>(path: &str) -> io::Result<Option<T>> {
    let entry = match fs::symlink_metadata(path) {
        Ok(entry) => entry,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let target = if entry.is_symlink() {
        fs::metadata(path)?
    } else {
        entry
    };
    if !target.is_file() {
        return Err(io::Error::other(
            "Primary auth record is not a regular file",
        ));
    }
    // Once an entry is present, an unexpected open or read failure must not
    // authorize a different login. Invalid content still uses the shared decoder.
    Ok(decode_auth_record(&fs::read(path)?))
}

fn read_auth_record<T: DeserializeOwned>(path: impl AsRef<Path>) -> io::Result<Option<T>> {
    match fs::read(path) {
        Ok(raw) => Ok(decode_auth_record(&raw)),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

pub fn load_auth_file<T: DeserializeOwned>(path: &str) -> Option<T> {
    read_auth_record(path).ok().flatten()
}

pub fn load_auth_file_value(path: &std::path::Path) -> Option<serde_json::Value> {
    read_auth_record(path).ok().flatten()
}

pub fn load_auth_file_with_legacy<T: DeserializeOwned>(
    primary: &std::path::Path,
    legacy: &std::path::Path,
) -> Option<T> {
    if let Some(value) = load_auth_file_value(primary) {
        return serde_json::from_value(value).ok();
    }
    if primary == legacy {
        None
    } else {
        load_auth_file_value(legacy).and_then(|value| serde_json::from_value(value).ok())
    }
}

pub fn delete_auth_file(primary: &std::path::Path, legacy: &std::path::Path) -> io::Result<()> {
    // Do not expose a lower-priority login while deleting the primary, or
    // replace the effective login if the legacy cleanup fails.
    if primary != legacy
        && let Err(err) = fs::remove_file(legacy)
        && err.kind() != io::ErrorKind::NotFound
    {
        return Err(err);
    }
    if let Err(err) = fs::remove_file(primary)
        && err.kind() != io::ErrorKind::NotFound
    {
        return Err(err);
    }
    Ok(())
}

pub fn write_atomically<T: Serialize>(path: &str, value: &T) -> Result<()> {
    let dir = std::path::Path::new(path)
        .parent()
        .ok_or_else(|| anyhow::anyhow!("invalid auth path"))?;
    fs::create_dir_all(dir)?;
    set_mode(dir, 0o700);

    let tmp = format!("{path}.tmp-{}", uuid::Uuid::new_v4());
    #[cfg(unix)]
    let mut out = {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)?
    };
    #[cfg(not(unix))]
    let mut out = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)?;
    out.write_all(to_string_pretty(value)?.as_bytes())?;
    out.sync_all()?;
    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    set_mode(std::path::Path::new(path), 0o600);
    Ok(())
}

fn set_mode(path: &std::path::Path, mode: u32) {
    #[cfg(unix)]
    {
        if let Ok(meta) = fs::metadata(path) {
            let mut permissions = meta.permissions();
            permissions.set_mode(mode);
            let _ = fs::set_permissions(path, permissions);
        }
    }
}

pub struct InMemoryAuthStore<T>
where
    T: Serialize + DeserializeOwned + Send + Sync + Clone,
{
    inner: std::sync::Arc<std::sync::Mutex<Option<T>>>,
}

impl<T> Default for InMemoryAuthStore<T>
where
    T: Serialize + DeserializeOwned + Send + Sync + Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<T> InMemoryAuthStore<T>
where
    T: Serialize + DeserializeOwned + Send + Sync + Clone,
{
    pub fn new() -> Self {
        Self {
            inner: std::sync::Arc::new(std::sync::Mutex::new(None)),
        }
    }
}

impl<T> Clone for InMemoryAuthStore<T>
where
    T: Serialize + DeserializeOwned + Send + Sync + Clone,
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> AuthStorage<T> for InMemoryAuthStore<T>
where
    T: Serialize + DeserializeOwned + Send + Sync + Clone,
{
    fn load(&self) -> Result<Option<T>> {
        let inner = self
            .inner
            .lock()
            .map_err(|err| anyhow::anyhow!(err.to_string()))?;
        Ok(inner.clone())
    }

    fn save(&self, value: T) -> Result<()> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|err| anyhow::anyhow!(err.to_string()))?;
        *inner = Some(value);
        Ok(())
    }

    fn clear(&self) -> Result<()> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|err| anyhow::anyhow!(err.to_string()))?;
        *inner = None;
        Ok(())
    }

    fn replace_if_unchanged<'a>(
        &'a self,
        expected: &'a T,
        next: Option<T>,
    ) -> AuthUpdateFuture<'a, T>
    where
        T: PartialEq + 'a,
    {
        Box::pin(async move {
            let mut inner = self
                .inner
                .lock()
                .map_err(|err| anyhow::anyhow!(err.to_string()))?;
            if inner.as_ref() != Some(expected) {
                return Ok(AuthUpdate::Changed(inner.clone()));
            }
            *inner = next;
            Ok(AuthUpdate::Applied)
        })
    }

    fn path(&self) -> String {
        "memory".to_string()
    }
}

#[cfg(test)]
pub fn fixture_store<T>() -> InMemoryAuthStore<T>
where
    T: Serialize + serde::de::DeserializeOwned + Send + Sync + Clone,
{
    InMemoryAuthStore::new()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct MockKeychain {
        values: Arc<Mutex<HashMap<(String, String), String>>>,
        expected_lock: Option<PathBuf>,
    }

    impl MockKeychain {
        fn assert_mutation_lock(&self) {
            if let Some(path) = self.expected_lock.as_deref() {
                let other_handle = open_auth_lock(path).unwrap();
                assert!(matches!(
                    other_handle.try_lock(),
                    Err(std::fs::TryLockError::WouldBlock)
                ));
            }
        }

        fn set_raw(&self, service: &str, account: &str, value: serde_json::Value) {
            self.assert_mutation_lock();
            self.values.lock().unwrap().insert(
                (service.to_string(), account.to_string()),
                value.to_string(),
            );
        }

        fn raw(&self, service: &str, account: &str) -> Option<String> {
            self.values
                .lock()
                .unwrap()
                .get(&(service.to_string(), account.to_string()))
                .cloned()
        }
    }

    impl Keychain for MockKeychain {
        fn read(&self, service: &str, account: &str) -> Result<Option<String>> {
            self.assert_mutation_lock();
            Ok(self.raw(service, account))
        }

        fn write(&self, service: &str, account: &str, value: &str) -> Result<()> {
            self.assert_mutation_lock();
            self.values.lock().unwrap().insert(
                (service.to_string(), account.to_string()),
                value.to_string(),
            );
            Ok(())
        }

        fn delete(&self, service: &str, account: &str) -> Result<()> {
            self.assert_mutation_lock();
            self.values
                .lock()
                .unwrap()
                .remove(&(service.to_string(), account.to_string()));
            Ok(())
        }
    }

    #[derive(Clone, Default)]
    struct ReadOnlyKeychain(MockKeychain);

    impl Keychain for ReadOnlyKeychain {
        fn read(&self, service: &str, account: &str) -> Result<Option<String>> {
            self.0.read(service, account)
        }

        fn write(&self, _service: &str, _account: &str, _value: &str) -> Result<()> {
            anyhow::bail!("read-only")
        }

        fn delete(&self, service: &str, account: &str) -> Result<()> {
            self.0.delete(service, account)
        }
    }

    fn temp_auth_path(dir: &tempfile::TempDir, name: &str) -> String {
        dir.path().join(name).to_string_lossy().to_string()
    }

    #[tokio::test]
    async fn primary_rotation_ignores_missing_or_inaccessible_legacy_lock() {
        for unavailable in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let primary = temp_auth_path(&temp, "xdg/auth.json");
            let legacy = temp_auth_path(&temp, "home/.config/auth.json");
            let home = temp.path().join("home");
            let hidden = json!("synthetic legacy profile");
            if unavailable {
                write_atomically(&legacy, &hidden).unwrap();
                // A directory cannot be opened as the lock file, even as root.
                fs::create_dir(auth_lock_path(&legacy)).unwrap();
            }
            let file = FileAuthStore::new(primary.clone(), legacy.clone());
            let composite = KeychainFileAuthStore::new(
                primary,
                legacy.clone(),
                "svc",
                "acct",
                true,
                MockKeychain::default(),
            );
            let original = json!("synthetic login");
            let rotated = json!("synthetic rotation");
            for store in [&file as &dyn AuthStorage<serde_json::Value>, &composite] {
                file.save(original.clone()).unwrap();
                assert!(matches!(
                    store
                        .replace_if_unchanged(&original, Some(rotated.clone()))
                        .await
                        .unwrap(),
                    AuthUpdate::Applied
                ));
                assert_eq!(store.load().unwrap(), Some(rotated.clone()));
                if unavailable {
                    assert!(store.clear().is_err());
                    assert_eq!(store.load().unwrap(), Some(rotated.clone()));
                    assert_eq!(load_auth_file(&legacy), Some(hidden.clone()));
                } else {
                    assert!(
                        !home.exists(),
                        "rotation must not create legacy directories"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn primary_logout_does_not_create_missing_legacy_directory() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp_auth_path(&temp, "xdg/auth.json");
        let legacy = temp_auth_path(&temp, "home/.config/auth.json");
        let store = FileAuthStore::new(primary, legacy);
        let original = json!("synthetic login");
        store.save(original.clone()).unwrap();
        store.clear().unwrap();
        assert_eq!(store.load().unwrap(), None);
        assert!(!temp.path().join("home").exists());

        store.save(original.clone()).unwrap();
        assert!(matches!(
            store.replace_if_unchanged(&original, None).await.unwrap(),
            AuthUpdate::Applied
        ));
        assert_eq!(store.load().unwrap(), None);
        assert!(!temp.path().join("home").exists());
    }

    #[test]
    fn healthy_primary_does_not_require_a_legacy_home_directory() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("unavailable-home");
        fs::write(&home, "synthetic non-directory").unwrap();
        let primary = temp_auth_path(&temp, "xdg/auth.json");
        let legacy = temp_auth_path(&temp, "unavailable-home/.config/auth.json");
        let store = FileAuthStore::new(primary, legacy);
        let value = json!("synthetic primary record");
        store.save(value.clone()).unwrap();
        assert_eq!(store.load().unwrap(), Some(value));
        store.clear().unwrap();
        assert_eq!(store.load().unwrap(), None);
        assert_eq!(fs::read_to_string(home).unwrap(), "synthetic non-directory");
    }

    #[tokio::test]
    async fn compare_and_mutation_use_the_same_profile_lock_as_save_and_clear() {
        let temp = tempfile::tempdir().unwrap();
        let file = temp_auth_path(&temp, "auth.json");
        let keychain = MockKeychain {
            expected_lock: Some(temp.path().join("auth.json.lock")),
            ..MockKeychain::default()
        };
        let store =
            KeychainFileAuthStore::new(file.clone(), file, "svc", "acct", true, keychain.clone());
        let original = json!("synthetic login");
        let rotated = json!("synthetic rotation");
        store.save(original.clone()).unwrap();
        assert!(matches!(
            store
                .replace_if_unchanged(&original, Some(rotated.clone()))
                .await
                .unwrap(),
            AuthUpdate::Applied
        ));
        assert!(
            matches!(store.replace_if_unchanged(&original, None).await.unwrap(), AuthUpdate::Changed(Some(value)) if value == rotated)
        );
        assert!(matches!(
            store.replace_if_unchanged(&rotated, None).await.unwrap(),
            AuthUpdate::Applied
        ));
        store.save(original).unwrap();
        store.clear().unwrap();
        assert_eq!(keychain.raw("svc", "acct"), None);
    }

    #[tokio::test]
    async fn account_boundary_compare_and_clear_preserves_independent_legacy() {
        for composite in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let primary = temp_auth_path(&temp, "primary.json");
            let legacy = temp_auth_path(&temp, "legacy/auth.json");
            let file = FileAuthStore::new(primary.clone(), legacy.clone());
            let mock = MockKeychain::default();
            let keychain = KeychainFileAuthStore::new(
                primary,
                legacy.clone(),
                "svc",
                "acct",
                true,
                mock.clone(),
            );
            let store: &dyn AuthStorage<serde_json::Value> =
                if composite { &keychain } else { &file };
            let current = json!("synthetic primary record");
            let fallback = json!("independent legacy record");
            file.save(current.clone()).unwrap();
            if composite {
                mock.set_raw("svc", "acct", fallback.clone());
                assert!(store.replace_if_unchanged(&current, None).await.is_err());
                assert_eq!(mock.raw("svc", "acct"), Some(fallback.to_string()));
                assert_eq!(store.load().unwrap(), Some(current.clone()));
                mock.delete("svc", "acct").unwrap();
            }
            assert!(matches!(
                store.replace_if_unchanged(&current, None).await.unwrap(),
                AuthUpdate::Applied
            ));
            assert_eq!(store.load().unwrap(), None);
            assert!(!Path::new(&legacy).parent().unwrap().exists());

            file.save(current.clone()).unwrap();
            let writer = FileAuthStore::new(legacy.clone(), legacy);
            writer.save(fallback.clone()).unwrap();
            let result = store.replace_if_unchanged(&current, None).await;
            assert_eq!(writer.load().unwrap(), Some(fallback));
            assert_eq!(store.load().unwrap(), Some(current.clone()));
            assert!(!matches!(result, Ok(AuthUpdate::Applied)));

            writer.save(current.clone()).unwrap();
            assert!(matches!(
                store.replace_if_unchanged(&current, None).await.unwrap(),
                AuthUpdate::Applied
            ));
            assert_eq!(store.load().unwrap(), None);
            assert_eq!(writer.load().unwrap(), None);

            file.save(current).unwrap();
            writer.save(json!("login for explicit logout")).unwrap();
            store.clear().unwrap();
            assert_eq!(store.load().unwrap(), None);
            assert_eq!(writer.load().unwrap(), None);
        }
    }

    #[tokio::test]
    async fn legacy_compare_and_clear_waits_for_a_login_on_the_same_file() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp_auth_path(&temp, "primary.json");
        let legacy = temp_auth_path(&temp, "legacy.json");
        let reader = FileAuthStore::new(primary.clone(), legacy.clone());
        let composite = KeychainFileAuthStore::new(
            primary,
            legacy.clone(),
            "svc",
            "acct",
            true,
            MockKeychain::default(),
        );
        let writer = FileAuthStore::new(legacy.clone(), legacy);
        let rejected = json!("rejected record");
        let replacement = json!("replacement record");
        for reader in [&reader as &dyn AuthStorage<serde_json::Value>, &composite] {
            writer.save(rejected.clone()).unwrap();
            // Another login already owns the same lock but has not committed yet.
            let login = lock_auth_file(&writer.lock_path()).unwrap();
            let mut clear = reader.replace_if_unchanged(&rejected, None);
            let (contended, notification) = tokio::sync::oneshot::channel();
            on_auth_lock_contention(move || contended.send(()).unwrap());
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                tokio::select! {
                    result = &mut clear => panic!("compare-and-clear did not wait for the overlapping login: {}", result.is_ok()),
                    result = notification => result.unwrap(),
                }
            }).await.unwrap();
            writer.save_locked(replacement.clone()).unwrap();
            drop(login);
            assert!(
                matches!(clear.await.unwrap(), AuthUpdate::Changed(Some(value)) if value == replacement)
            );
            assert_eq!(writer.load().unwrap(), Some(replacement.clone()));
        }
    }

    #[test]
    fn logout_waits_for_uncommitted_first_legacy_login() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp_auth_path(&temp, "xdg/auth.json");
        let legacy = temp_auth_path(&temp, "home/auth.json");
        let writer = FileAuthStore::new(legacy.clone(), legacy.clone());
        let clearer = FileAuthStore::new(primary, legacy.clone());
        let record = json!("synthetic login");
        clearer.save(record.clone()).unwrap();
        let login = lock_auth_file(&writer.lock_path()).unwrap();
        assert!(!Path::new(&legacy).exists());
        let (entered, waiting) = std::sync::mpsc::channel();
        let logout = std::thread::spawn(move || {
            on_auth_lock_contention(move || entered.send(()).unwrap());
            clearer.clear().unwrap();
            assert_eq!(clearer.load().unwrap(), None);
        });
        let waited = waiting.recv_timeout(std::time::Duration::from_secs(2));
        if waited.is_ok() {
            writer.save_locked(record).unwrap();
        }
        drop(login);
        logout.join().unwrap();
        waited.expect("logout skipped a lock already owned by a first legacy login");
        assert_eq!(writer.load().unwrap(), None);
    }

    #[tokio::test]
    async fn equivalent_file_paths_acquire_only_one_record_lock() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp_auth_path(&temp, "auth.json");
        let legacy = temp_auth_path(&temp, "./auth.json");
        let store = FileAuthStore::new(primary, legacy);
        let value = json!("record");
        store.save(value.clone()).unwrap();
        assert!(matches!(
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                store.replace_if_unchanged(&value, None)
            )
            .await
            .expect("aliases must not lock one record twice")
            .unwrap(),
            AuthUpdate::Applied
        ));
        assert_eq!(store.load().unwrap(), None);
    }

    #[test]
    fn failed_legacy_cleanup_keeps_the_authoritative_file() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp_auth_path(&temp, "primary.json");
        let legacy = temp_auth_path(&temp, "legacy.json");
        let store = FileAuthStore::new(primary, legacy.clone());
        let authoritative = json!("authoritative record");
        store.save(authoritative.clone()).unwrap();
        fs::create_dir(legacy).unwrap();
        assert!(store.clear().is_err());
        assert_eq!(store.load().unwrap(), Some(authoritative));
    }

    #[tokio::test]
    async fn replace_updates_the_file_loaded_in_preference_to_keychain() {
        for legacy_only in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let primary = temp_auth_path(&temp, "primary.json");
            let legacy = temp_auth_path(&temp, "legacy.json");
            let effective = if legacy_only { &legacy } else { &primary };
            let old = json!("file record");
            let next = json!("rotated file record");
            let hidden = json!("separate keychain record");
            write_atomically(effective, &old).unwrap();
            let keychain = MockKeychain::default();
            keychain.set_raw("svc", "acct", hidden.clone());
            let store = KeychainFileAuthStore::new(
                primary.clone(),
                legacy.clone(),
                "svc",
                "acct",
                true,
                keychain.clone(),
            );
            assert!(matches!(
                store
                    .replace_if_unchanged(&old, Some(next.clone()))
                    .await
                    .unwrap(),
                AuthUpdate::Applied
            ));
            assert_eq!(store.load().unwrap(), Some(next.clone()));
            assert_eq!(keychain.raw("svc", "acct"), Some(hidden.to_string()));
            assert_eq!(load_auth_file::<serde_json::Value>(effective), Some(next));
            if legacy_only {
                assert!(
                    !Path::new(&primary).exists(),
                    "rotation must not migrate legacy"
                );
            }
        }
    }

    #[tokio::test]
    async fn replace_falls_back_to_file_when_effective_keychain_is_read_only() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp_auth_path(&temp, "primary.json");
        let legacy = temp_auth_path(&temp, "legacy.json");
        let old = json!("keychain record");
        let next = json!("rotated record");
        let keychain = ReadOnlyKeychain::default();
        keychain.0.set_raw("svc", "acct", old.clone());
        let store = KeychainFileAuthStore::new(
            primary.clone(),
            legacy,
            "svc",
            "acct",
            true,
            keychain.clone(),
        );
        assert!(matches!(
            store
                .replace_if_unchanged(&old, Some(next.clone()))
                .await
                .unwrap(),
            AuthUpdate::Applied
        ));
        assert_eq!(store.load().unwrap(), Some(next.clone()));
        assert_eq!(load_auth_file::<serde_json::Value>(&primary), Some(next));
        assert_eq!(keychain.0.raw("svc", "acct"), Some(old.to_string()));
    }

    #[test]
    fn synchronous_auth_lock_returns_timed_out_at_its_deadline() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("auth.json.lock");
        let held = lock_auth_file(&path).unwrap();
        let waiter = open_auth_lock(&path).unwrap();
        let error = wait_for_auth_lock_until(&waiter, Instant::now()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(matches!(
            waiter.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(held);
        wait_for_auth_lock_until(&waiter, Instant::now()).unwrap();
    }

    #[tokio::test]
    async fn legacy_lock_failure_does_not_authorize_keychain_fallback_or_mutation() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp_auth_path(&temp, "primary.json");
        let legacy = temp_auth_path(&temp, "legacy.json");
        let file_value = json!("synthetic legacy record");
        write_atomically(&legacy, &file_value).unwrap();
        fs::create_dir(auth_lock_path(&legacy)).unwrap();
        let keychain = MockKeychain::default();
        let keychain_value = json!("synthetic keychain record");
        keychain.set_raw("svc", "acct", keychain_value.clone());
        let store = KeychainFileAuthStore::new(
            primary.clone(),
            legacy.clone(),
            "svc",
            "acct",
            true,
            keychain.clone(),
        );

        assert!(store.load().is_err());
        assert!(store.load_async().await.is_err());
        assert!(
            store
                .replace_if_unchanged(&keychain_value, Some(json!("rotation")))
                .await
                .is_err()
        );
        assert!(store.clear().is_err());
        assert_eq!(
            keychain.raw("svc", "acct"),
            Some(keychain_value.to_string())
        );
        assert_eq!(load_auth_file(&legacy), Some(file_value));
        assert!(!Path::new(&primary).exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wave3b_primary_io_errors_forbid_lower_priority_credentials() {
        let temp = tempfile::tempdir().unwrap();
        let directory = temp_auth_path(&temp, "primary_directory");
        fs::create_dir(&directory).unwrap();
        let loop_path = temp.path().join("loop");
        std::os::unix::fs::symlink(&loop_path, &loop_path).unwrap();
        let not_dir = temp.path().join("regular-file");
        fs::write(&not_dir, b"fixture").unwrap();
        let paths = [
            directory,
            loop_path.join("auth.json").to_string_lossy().into_owned(),
            not_dir.join("auth.json").to_string_lossy().into_owned(),
        ];
        let legacy = temp_auth_path(&temp, "legacy.json");
        let record = json!("synthetic legacy credentials");
        write_atomically(&legacy, &record).unwrap();
        let keychain = MockKeychain::default();
        let key = json!("synthetic keychain credentials");
        keychain.set_raw("svc", "acct", key.clone());

        for primary in paths {
            for fallback in [&legacy, &temp_auth_path(&temp, "missing.json")] {
                let store = KeychainFileAuthStore::<serde_json::Value, _>::new(
                    primary.clone(),
                    fallback.clone(),
                    "svc",
                    "acct",
                    true,
                    keychain.clone(),
                );
                assert!(
                    store.load().is_err(),
                    "sync load admitted an unavailable primary: {primary}"
                );
                assert!(
                    store.load_async().await.is_err(),
                    "async load admitted an unavailable primary: {primary}"
                );
                assert_eq!(load_auth_file::<serde_json::Value>(&primary), None);
            }
        }
        assert_eq!(load_auth_file(&legacy), Some(record));
        assert_eq!(keychain.raw("svc", "acct"), Some(key.to_string()));
    }

    #[tokio::test]
    async fn invalid_utf8_in_ignored_field_uses_the_same_fallback_for_load_and_cas() {
        #[derive(Clone, Debug, PartialEq, Serialize, serde::Deserialize)]
        struct Record {
            name: String,
        }

        let temp = tempfile::tempdir().unwrap();
        let primary = temp_auth_path(&temp, "primary.json");
        let legacy = temp_auth_path(&temp, "legacy.json");
        let corrupted = b"{\"name\":\"damaged record\",\"ignored\":\"\xff\"}";
        fs::write(&primary, corrupted).unwrap();
        let previous = Record {
            name: "legacy record".into(),
        };
        let next = Record {
            name: "updated record".into(),
        };
        write_atomically(&legacy, &previous).unwrap();
        let store = KeychainFileAuthStore::new(
            primary.clone(),
            legacy.clone(),
            "svc",
            "acct",
            false,
            StubKeychain,
        );

        assert_eq!(store.load().unwrap(), Some(previous.clone()));
        assert_eq!(store.load_async().await.unwrap(), Some(previous.clone()));
        assert!(matches!(
            store
                .replace_if_unchanged(&previous, Some(next.clone()))
                .await
                .unwrap(),
            AuthUpdate::Applied
        ));
        assert_eq!(store.load().unwrap(), Some(next));
        assert_eq!(store.path(), legacy);
        assert_eq!(fs::read(&primary).unwrap(), corrupted);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_probe_error_is_not_a_missing_record() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp_auth_path(&temp, "primary.json");
        // Unlike chmod, a loop in a parent component fails metadata lookup
        // irrespective of the test process's permissions.
        std::os::unix::fs::symlink("loop", temp.path().join("loop")).unwrap();
        let legacy = temp_auth_path(&temp, "loop/legacy.json");
        let probe_error = fs::symlink_metadata(&legacy).unwrap_err().kind();
        let keychain = MockKeychain::default();
        let fallback = json!("synthetic keychain record");
        keychain.set_raw("svc", "acct", fallback.clone());
        let store = KeychainFileAuthStore::new(
            primary.clone(),
            legacy,
            "svc",
            "acct",
            true,
            keychain.clone(),
        );

        for result in [store.load(), store.load_async().await] {
            let error = result.unwrap_err();
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                probe_error
            );
        }
        assert!(
            store
                .replace_if_unchanged(&fallback, Some(json!("replacement")))
                .await
                .is_err()
        );
        assert_eq!(keychain.raw("svc", "acct"), Some(fallback.to_string()));
        assert!(!Path::new(&primary).exists());

        let primary_value = json!("readable primary record");
        write_atomically(&primary, &primary_value).unwrap();
        assert_eq!(store.load().unwrap(), Some(primary_value.clone()));
        assert_eq!(store.load_async().await.unwrap(), Some(primary_value));
    }

    #[tokio::test]
    async fn keychain_read_ignores_unreadable_legacy_but_cas_does_not() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp_auth_path(&temp, "primary.json");
        let legacy = temp_auth_path(&temp, "legacy.json");
        fs::create_dir(&legacy).unwrap(); // Cannot be read as a record, even as root.
        let previous = json!("synthetic keychain record");
        let keychain = MockKeychain::default();
        keychain.set_raw("svc", "acct", previous.clone());
        let store = KeychainFileAuthStore::new(
            primary.clone(),
            legacy,
            "svc",
            "acct",
            true,
            keychain.clone(),
        );

        assert_eq!(store.load().unwrap(), Some(previous.clone()));
        assert_eq!(store.load_async().await.unwrap(), Some(previous.clone()));
        assert!(
            store
                .replace_if_unchanged(&previous, Some(json!("rotation")))
                .await
                .is_err()
        );
        assert_eq!(keychain.raw("svc", "acct"), Some(previous.to_string()));
        assert!(!Path::new(&primary).exists());
    }

    #[test]
    fn store_reports_legacy_when_legacy_is_the_effective_record() {
        let temp = tempfile::tempdir().unwrap();
        let primary = temp_auth_path(&temp, "primary.json");
        let legacy = temp_auth_path(&temp, "legacy.json");
        let value = json!("synthetic file record");
        write_atomically(&legacy, &value).unwrap();
        let keychain = MockKeychain::default();
        keychain.set_raw("svc", "acct", json!("shadowed keychain record"));
        let store = KeychainFileAuthStore::<serde_json::Value, _>::new(
            primary,
            legacy.clone(),
            "svc",
            "acct",
            true,
            keychain,
        );
        assert_eq!(store.load().unwrap(), Some(value));
        assert_eq!(store.path(), legacy);
    }

    #[test]
    fn keychain_file_store_loads_file_before_keychain() {
        let temp = tempfile::TempDir::new().unwrap();
        let file = temp_auth_path(&temp, "auth.json");
        let legacy = temp_auth_path(&temp, "legacy.json");
        write_atomically(&file, &json!({"source": "file"})).unwrap();

        let keychain = MockKeychain::default();
        keychain.set_raw("svc", "acct", json!({"source": "keychain"}));

        let store: KeychainFileAuthStore<serde_json::Value, _> =
            KeychainFileAuthStore::new(file.clone(), legacy, "svc", "acct", true, keychain);

        let loaded = store.load().unwrap().unwrap();
        assert_eq!(loaded["source"], json!("file"));
        assert_eq!(store.path(), file);
    }

    #[test]
    fn keychain_file_store_falls_back_to_keychain_when_file_missing() {
        let temp = tempfile::TempDir::new().unwrap();
        let file = temp_auth_path(&temp, "auth.json");
        let legacy = temp_auth_path(&temp, "legacy.json");
        let keychain = MockKeychain::default();
        keychain.set_raw("svc", "acct", json!({"source": "keychain"}));

        let store: KeychainFileAuthStore<serde_json::Value, _> =
            KeychainFileAuthStore::new(file, legacy, "svc", "acct", true, keychain);

        let loaded = store.load().unwrap().unwrap();
        assert_eq!(loaded["source"], json!("keychain"));
        assert_eq!(store.path(), "macOS Keychain");
    }

    #[test]
    fn keychain_file_store_saves_and_clears_keychain_when_enabled() {
        let temp = tempfile::TempDir::new().unwrap();
        let file = temp_auth_path(&temp, "auth.json");
        let legacy = temp_auth_path(&temp, "legacy.json");
        write_atomically(&file, &json!({"source": "file"})).unwrap();

        let keychain = MockKeychain::default();
        let store: KeychainFileAuthStore<serde_json::Value, _> =
            KeychainFileAuthStore::new(file.clone(), legacy, "svc", "acct", true, keychain.clone());

        store.save(json!({"source": "saved"})).unwrap();
        let raw = keychain.raw("svc", "acct").unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&raw).unwrap()["source"],
            json!("saved")
        );

        store.clear().unwrap();
        assert!(keychain.raw("svc", "acct").is_none());
        assert!(!std::path::Path::new(&file).exists());
    }

    #[test]
    fn keychain_file_store_falls_back_to_file_when_keychain_write_fails() {
        let temp = tempfile::TempDir::new().unwrap();
        let file = temp_auth_path(&temp, "auth.json");
        let legacy = temp_auth_path(&temp, "legacy.json");
        let store: KeychainFileAuthStore<serde_json::Value, _> = KeychainFileAuthStore::new(
            file.clone(),
            legacy,
            "svc",
            "acct",
            true,
            ReadOnlyKeychain::default(),
        );

        store.save(json!({"source": "file-fallback"})).unwrap();
        assert_eq!(
            store.load().unwrap().unwrap()["source"],
            json!("file-fallback")
        );
        assert_eq!(store.path(), file);
        assert!(std::path::Path::new(&file).exists());
    }

    #[test]
    fn keychain_file_store_uses_file_when_keychain_disabled() {
        let temp = tempfile::TempDir::new().unwrap();
        let file = temp_auth_path(&temp, "auth.json");
        let legacy = temp_auth_path(&temp, "legacy.json");
        let keychain = MockKeychain::default();
        let store: KeychainFileAuthStore<serde_json::Value, _> = KeychainFileAuthStore::new(
            file.clone(),
            legacy,
            "svc",
            "acct",
            false,
            keychain.clone(),
        );

        store.save(json!({"source": "file"})).unwrap();
        assert!(keychain.raw("svc", "acct").is_none());
        assert_eq!(store.path(), file);
        assert_eq!(store.load().unwrap().unwrap()["source"], json!("file"));
    }
}
