use std::{
    collections::BTreeSet,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Context, Result, bail};
use tokio::sync::watch;

use super::{
    AccessRegistry, MAX_ACCESS_REGISTRY_BYTES, OzonCredentialBinding, WbCredentialBinding,
};

pub(super) fn read_registry_bytes(path: &Path) -> Result<Vec<u8>> {
    let mut contents = Vec::new();
    read_registry_bytes_into(path, &mut contents)?;
    Ok(contents)
}

fn read_registry_bytes_into(path: &Path, contents: &mut Vec<u8>) -> Result<()> {
    contents.clear();
    let file = File::open(path)
        .with_context(|| format!("не удалось прочитать реестр доступа {}", path.display()))?;
    if let Ok(meta) = file.metadata() {
        let hint = usize::try_from(meta.len().min(MAX_ACCESS_REGISTRY_BYTES))
            .unwrap_or(0)
            .saturating_add(1);
        if contents.capacity() < hint {
            contents.reserve(hint);
        }
    }
    file.take(MAX_ACCESS_REGISTRY_BYTES + 1)
        .read_to_end(contents)
        .with_context(|| format!("не удалось прочитать реестр доступа {}", path.display()))?;
    if contents.len() as u64 > MAX_ACCESS_REGISTRY_BYTES {
        bail!(
            "реестр доступа {} превышает безопасный лимит {} байт",
            path.display(),
            MAX_ACCESS_REGISTRY_BYTES
        );
    }
    Ok(())
}

/// The parsed registry together with the exact bytes it was parsed from.
///
/// Keying the cache on the file contents — rather than on a modification
/// timestamp — keeps hot reload exactly as eager as it was before: any edit
/// changes the bytes, and any byte change re-parses and re-validates.
#[derive(Debug)]
struct CachedRegistry {
    raw: Vec<u8>,
    registry: Arc<AccessRegistry>,
    jwt_oidc_validated: bool,
}

#[cfg(test)]
#[derive(Debug)]
struct TestLoadBlockState {
    entered: tokio::sync::Notify,
    released: Mutex<bool>,
    release: std::sync::Condvar,
}

#[cfg(test)]
#[derive(Debug)]
pub(super) struct TestLoadBlockControl(Arc<TestLoadBlockState>);

#[cfg(test)]
impl TestLoadBlockControl {
    pub(super) async fn wait_until_entered(&self) {
        self.0.entered.notified().await;
    }

    pub(super) fn release(&self) {
        let mut released = self
            .0
            .released
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *released = true;
        drop(released);
        self.0.release.notify_all();
    }
}

#[cfg(test)]
impl Drop for TestLoadBlockControl {
    fn drop(&mut self) {
        self.release();
    }
}

/// Test-only observation points for [`RegistrySource::load`].
#[derive(Debug, Default)]
struct LoadInstrumentation {
    #[cfg(test)]
    load_count: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    last_load_thread: Mutex<Option<std::thread::ThreadId>>,
    #[cfg(test)]
    panic_next_load: AtomicBool,
    #[cfg(test)]
    block_next_load: Mutex<Option<Arc<TestLoadBlockState>>>,
}

#[cfg(not(test))]
impl LoadInstrumentation {
    #[allow(
        clippy::unused_self,
        reason = "the production hook deliberately observes nothing"
    )]
    const fn entering_load(&self) {}
}

#[cfg(test)]
impl LoadInstrumentation {
    fn entering_load(&self) {
        self.load_count.fetch_add(1, Ordering::Relaxed);
        *self
            .last_load_thread
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(std::thread::current().id());
        assert!(
            !self.panic_next_load.swap(false, Ordering::Relaxed),
            "injected registry load panic"
        );
        let block = {
            let mut block_next_load = self
                .block_next_load
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let block = block_next_load.take();
            drop(block_next_load);
            block
        };
        if let Some(block) = block {
            block.entered.notify_one();
            let mut released = block
                .released
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            while !*released {
                released = block
                    .release
                    .wait(released)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            drop(released);
        }
    }
}

type BatchResult = Result<Arc<AccessRegistry>, String>;
type BatchTx = watch::Sender<Option<BatchResult>>;
type BatchRx = watch::Receiver<Option<BatchResult>>;

enum BatchRole {
    Leader(Arc<NextBatch>, BatchTx),
    Follower(BatchRx),
}

/// Coalesces callers that arrive while a blocking reload is already in flight
/// into a single *subsequent* read. Callers never join an already-started read,
/// preserving linearizability and immediate revocation visibility.
struct NextBatch {
    rx_template: watch::Receiver<Option<BatchResult>>,
}

#[derive(Debug)]
struct RegistrySourceInner {
    tenant_stop: OnceLock<Arc<Path>>,
    path: Arc<Path>,
    credential_bindings: BTreeSet<OzonCredentialBinding>,
    wb_credential_bindings: BTreeSet<WbCredentialBinding>,
    cache: RwLock<Option<CachedRegistry>>,
    read_buf: Mutex<Vec<u8>>,
    jwt_oidc_bindings_required: AtomicBool,
    async_load_gate: Arc<tokio::sync::Semaphore>,
    next_batch: Mutex<Option<Arc<NextBatch>>>,
    instrumentation: LoadInstrumentation,
    #[cfg(test)]
    _fixture: Option<tempfile::TempPath>,
}

impl std::fmt::Debug for NextBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NextBatch")
    }
}

#[derive(Debug, Clone)]
pub struct RegistrySource(Arc<RegistrySourceInner>);

impl RegistrySource {
    #[cfg(test)]
    pub(crate) fn fixture(registry: &impl serde::Serialize) -> Self {
        let path = crate::test_support::registry_file(registry);
        let path_buf = path.to_path_buf();
        Self::new_with_fixture(path_buf, Some(path)).unwrap()
    }

    pub fn new(path: impl Into<PathBuf>) -> Result<Self> {
        Self::new_with_fixture(path, None)
    }

    fn new_with_fixture(
        path: impl Into<PathBuf>,
        #[cfg(test)] fixture: Option<tempfile::TempPath>,
        #[cfg(not(test))] _fixture: Option<()>,
    ) -> Result<Self> {
        let path: Arc<Path> = path.into().into();
        let mut raw = Vec::new();
        read_registry_bytes_into(&path, &mut raw)?;
        let registry = AccessRegistry::from_slice(&raw, &path)?;
        let read_cap = raw.capacity();
        Ok(Self(Arc::new(RegistrySourceInner {
            tenant_stop: OnceLock::new(),
            path,
            credential_bindings: OzonCredentialBinding::snapshot(&registry),
            wb_credential_bindings: WbCredentialBinding::snapshot(&registry),
            cache: RwLock::new(Some(CachedRegistry {
                raw,
                registry: Arc::new(registry),
                jwt_oidc_validated: false,
            })),
            read_buf: Mutex::new(Vec::with_capacity(read_cap)),
            jwt_oidc_bindings_required: AtomicBool::new(false),
            async_load_gate: Arc::new(tokio::sync::Semaphore::new(1)),
            next_batch: Mutex::new(None),
            instrumentation: LoadInstrumentation::default(),
            #[cfg(test)]
            _fixture: fixture,
        })))
    }

    pub(crate) fn set_tenant_stop(&self, path: Arc<Path>) {
        let _ = self.0.tenant_stop.set(path);
    }

    /// Returns the current access registry, re-parsing it only when the file
    /// contents actually changed.
    pub fn load(&self) -> Result<Arc<AccessRegistry>> {
        self.0.instrumentation.entering_load();
        if let Some(flag) = self.0.tenant_stop.get()
            && !matches!(std::fs::symlink_metadata(flag), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
        {
            bail!("tenant disabled");
        }

        let mut buf = self
            .0
            .read_buf
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        read_registry_bytes_into(&self.0.path, &mut buf)?;
        if let Some((cached, validated)) = self.cached(&buf) {
            drop(buf);
            if !validated && self.jwt_oidc_required() {
                cached.validate_jwt_oidc_bindings()?;
                let mut guard = self.write_cache();
                if let Some(entry) = guard.as_mut()
                    && Arc::ptr_eq(&entry.registry, &cached)
                {
                    entry.jwt_oidc_validated = true;
                }
            }
            return Ok(cached);
        }
        if self.0.tenant_stop.get().is_some() {
            bail!("tenant access registry changed; restart required");
        }
        let raw = buf.clone();
        drop(buf);

        let registry = AccessRegistry::from_slice(&raw, &self.0.path)?;
        let jwt_required = self.jwt_oidc_required();
        if jwt_required {
            registry.validate_jwt_oidc_bindings()?;
        }
        if OzonCredentialBinding::snapshot(&registry) != self.0.credential_bindings {
            bail!(
                "MCP_ACCESS_CONFIG_RESTART_REQUIRED: привязки Ozon credentials изменились; перезапустите MCP, чтобы атомарно перечитать реестр и ключи"
            );
        }
        if WbCredentialBinding::snapshot(&registry) != self.0.wb_credential_bindings {
            bail!(
                "MCP_ACCESS_CONFIG_RESTART_REQUIRED: привязки Wildberries credentials изменились; перезапустите MCP, чтобы атомарно перечитать реестр и ключи"
            );
        }
        let registry = Arc::new(registry);
        *self.write_cache() = Some(CachedRegistry {
            raw,
            registry: Arc::clone(&registry),
            jwt_oidc_validated: jwt_required,
        });
        Ok(registry)
    }

    /// Enables the JWT-only immutable-subject contract for this source and all
    /// of its clones, including future hot reloads.
    pub(crate) fn require_jwt_oidc_bindings(&self) -> Result<()> {
        let snapshot = self.load()?;
        snapshot.validate_jwt_oidc_bindings()?;
        {
            let mut guard = self.write_cache();
            if let Some(entry) = guard.as_mut()
                && Arc::ptr_eq(&entry.registry, &snapshot)
            {
                entry.jwt_oidc_validated = true;
            }
        }
        self.0
            .jwt_oidc_bindings_required
            .store(true, Ordering::Release);
        Ok(())
    }

    fn jwt_oidc_required(&self) -> bool {
        self.0.jwt_oidc_bindings_required.load(Ordering::Acquire)
    }

    /// Loads and validates the hot-reloadable registry without blocking a
    /// Tokio runtime worker on filesystem I/O or JSON validation.
    ///
    /// At most one blocking filesystem task runs at a time. Callers arriving
    /// while a load is in flight coalesce into the *next* reload started after
    /// their arrival, so concurrent traffic shares I/O without ever serving
    /// stale permissions after a revocation.
    pub(crate) async fn load_async(&self) -> Result<Arc<AccessRegistry>> {
        loop {
            if let Ok(permit) = Arc::clone(&self.0.async_load_gate).try_acquire_owned() {
                return self.run_blocking_load(permit, None).await;
            }

            match self.join_or_create_batch() {
                BatchRole::Leader(batch, tx) => {
                    return self.lead_batch(batch, tx).await;
                }
                BatchRole::Follower(mut rx) => {
                    let existing = rx.borrow().clone();
                    if let Some(result) = existing {
                        return result.map_err(anyhow::Error::msg);
                    }
                    if rx.changed().await.is_ok() {
                        let ready = rx.borrow().clone();
                        if let Some(result) = ready {
                            return result.map_err(anyhow::Error::msg);
                        }
                    }
                    // The leader was cancelled before acquiring the gate; retry.
                }
            }
        }
    }

    fn join_or_create_batch(&self) -> BatchRole {
        let mut slot = self
            .0
            .next_batch
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = slot.as_ref() {
            let rx = existing.rx_template.clone();
            drop(slot);
            return BatchRole::Follower(rx);
        }
        let (tx, rx_template) = watch::channel(None);
        let batch = Arc::new(NextBatch { rx_template });
        *slot = Some(Arc::clone(&batch));
        drop(slot);
        BatchRole::Leader(batch, tx)
    }

    async fn lead_batch(&self, batch: Arc<NextBatch>, tx: BatchTx) -> Result<Arc<AccessRegistry>> {
        let _cleanup = BatchSlotCleanup {
            inner: Arc::clone(&self.0),
            batch: Arc::clone(&batch),
        };
        let permit = Arc::clone(&self.0.async_load_gate)
            .acquire_owned()
            .await
            .map_err(|_| anyhow::anyhow!("фоновая загрузка реестра доступа остановлена"))?;
        self.clear_batch_slot(&batch);
        self.run_blocking_load(permit, Some(tx)).await
    }

    fn clear_batch_slot(&self, batch: &Arc<NextBatch>) {
        let mut slot = self
            .0
            .next_batch
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, batch))
        {
            *slot = None;
        }
        drop(slot);
    }

    async fn run_blocking_load(
        &self,
        permit: tokio::sync::OwnedSemaphorePermit,
        broadcast: Option<watch::Sender<Option<BatchResult>>>,
    ) -> Result<Arc<AccessRegistry>> {
        let source = Self(Arc::clone(&self.0));
        let handle = tokio::task::spawn_blocking(move || {
            // Keep the shared permit inside the blocking closure so a timed-out
            // caller cannot trigger piled-up detached filesystem tasks.
            let _permit = permit;
            let result = source.load();
            if let Some(tx) = broadcast {
                let shared = match &result {
                    Ok(registry) => Ok(Arc::clone(registry)),
                    Err(error) => Err(error.to_string()),
                };
                let _ = tx.send(Some(shared));
            }
            result
        });
        handle.await.map_err(|_| {
            anyhow::anyhow!("не удалось безопасно выполнить фоновую загрузку реестра доступа")
        })?
    }

    fn cached(&self, raw: &[u8]) -> Option<(Arc<AccessRegistry>, bool)> {
        let cache = self.read_cache();
        let cached = cache.as_ref()?;
        let found =
            (cached.raw == raw).then(|| (Arc::clone(&cached.registry), cached.jwt_oidc_validated));
        drop(cache);
        found
    }

    fn read_cache(&self) -> RwLockReadGuard<'_, Option<CachedRegistry>> {
        self.0.cache.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write_cache(&self) -> RwLockWriteGuard<'_, Option<CachedRegistry>> {
        self.0.cache.write().unwrap_or_else(PoisonError::into_inner)
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.0.path
    }

    #[cfg(test)]
    pub(crate) fn load_count(&self) -> u64 {
        self.0.instrumentation.load_count.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn last_load_thread(&self) -> Option<std::thread::ThreadId> {
        *self
            .0
            .instrumentation
            .last_load_thread
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(super) fn panic_on_next_load(&self) {
        self.0
            .instrumentation
            .panic_next_load
            .store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn block_next_load(&self) -> TestLoadBlockControl {
        let state = Arc::new(TestLoadBlockState {
            entered: tokio::sync::Notify::new(),
            released: Mutex::new(false),
            release: std::sync::Condvar::new(),
        });
        let previous = self
            .0
            .instrumentation
            .block_next_load
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .replace(Arc::clone(&state));
        assert!(previous.is_none(), "only one load may be blocked at a time");
        TestLoadBlockControl(state)
    }
}

/// Clears `next_batch` if a leader is cancelled before entering `spawn_blocking`.
struct BatchSlotCleanup {
    inner: Arc<RegistrySourceInner>,
    batch: Arc<NextBatch>,
}

impl Drop for BatchSlotCleanup {
    fn drop(&mut self) {
        let mut slot = self
            .inner
            .next_batch
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, &self.batch))
        {
            *slot = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn load_async_coalesces_concurrent_waiters_and_reflects_revocation_linearizably() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("access.json");
        let initial = json!({
            "version": 1,
            "actors": [
                {"id": "admin", "name": "Admin", "role": "admin"},
                {"id": "bob", "name": "Bob", "role": "manager"}
            ],
            "accounts": []
        });
        std::fs::write(&path, serde_json::to_vec(&initial).unwrap()).unwrap();
        let source = RegistrySource::new(&path).unwrap();

        let block = source.block_next_load();
        let first_source = source.clone();
        let first = tokio::spawn(async move { first_source.load_async().await });
        block.wait_until_entered().await;

        // Revoke "bob" on disk while the first load is blocked.
        let revoked = json!({
            "version": 1,
            "actors": [
                {"id": "admin", "name": "Admin", "role": "admin"}
            ],
            "accounts": []
        });
        std::fs::write(&path, serde_json::to_vec(&revoked).unwrap()).unwrap();

        // Launch 16 concurrent callers AFTER the revocation write completed.
        let mut waiters = Vec::with_capacity(16);
        for _ in 0..16 {
            let s = source.clone();
            waiters.push(tokio::spawn(async move { s.load_async().await }));
        }
        // Let all 16 tasks enqueue onto the single next batch.
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        block.release();

        let _ = first.await.unwrap().unwrap();
        for waiter in waiters {
            let reg = waiter.await.unwrap().unwrap();
            assert!(
                reg.actor("bob").is_err(),
                "callers arriving after revocation must never observe stale permissions"
            );
        }
        assert!(
            source.load_count() <= 3,
            "expected 16 concurrent waiters to coalesce into <= 3 total loads, got {}",
            source.load_count()
        );
    }

    #[tokio::test]
    async fn load_async_recovers_when_coalesced_leader_is_cancelled() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("access.json");
        let initial = json!({
            "version": 1,
            "actors": [{"id": "admin", "name": "Admin", "role": "admin"}],
            "accounts": []
        });
        std::fs::write(&path, serde_json::to_vec(&initial).unwrap()).unwrap();
        let source = RegistrySource::new(&path).unwrap();

        let block = source.block_next_load();
        let first_source = source.clone();
        let first = tokio::spawn(async move { first_source.load_async().await });
        block.wait_until_entered().await;

        let updated = json!({
            "version": 1,
            "actors": [
                {"id": "admin", "name": "Admin", "role": "admin"},
                {"id": "alice", "name": "Alice", "role": "manager"}
            ],
            "accounts": []
        });
        std::fs::write(&path, serde_json::to_vec(&updated).unwrap()).unwrap();

        // First queued task becomes the next-batch leader and awaits async_load_gate.
        let leader_source = source.clone();
        let leader = tokio::spawn(async move { leader_source.load_async().await });
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;

        // Followers subscribe to the leader's batch.
        let mut followers = Vec::with_capacity(4);
        for _ in 0..4 {
            let s = source.clone();
            followers.push(tokio::spawn(async move { s.load_async().await }));
        }
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;

        // Cancel the leader while still blocked on async_load_gate.
        leader.abort();
        let _ = leader.await;
        block.release();

        let _ = first.await.unwrap().unwrap();
        for follower in followers {
            let reg = tokio::time::timeout(std::time::Duration::from_secs(5), follower)
                .await
                .expect("followers must not hang when coalesced leader is cancelled")
                .unwrap()
                .unwrap();
            assert!(reg.actor("alice").is_ok());
        }
    }

    #[tokio::test]
    async fn load_async_broadcasts_config_errors_to_coalesced_followers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("access.json");
        let initial = json!({
            "version": 1,
            "actors": [{"id": "admin", "name": "Admin", "role": "admin"}],
            "accounts": []
        });
        std::fs::write(&path, serde_json::to_vec(&initial).unwrap()).unwrap();
        let source = RegistrySource::new(&path).unwrap();

        let block = source.block_next_load();
        let first_source = source.clone();
        let first = tokio::spawn(async move { first_source.load_async().await });
        block.wait_until_entered().await;

        // Corrupt access.json while the first load is in flight.
        std::fs::write(&path, b"{not valid json").unwrap();

        let mut waiters = Vec::with_capacity(4);
        for _ in 0..4 {
            let s = source.clone();
            waiters.push(tokio::spawn(async move { s.load_async().await }));
        }
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        block.release();

        assert!(
            first.await.unwrap().is_err(),
            "in-flight load must fail closed on invalid configuration"
        );
        for waiter in waiters {
            assert!(
                waiter.await.unwrap().is_err(),
                "coalesced callers must fail closed on invalid configuration"
            );
        }
    }
}
