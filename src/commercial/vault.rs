//! Single-writer, per-tenant sealed records. Only the operator provisions keys.
//! The first key seals new records. Optional old keys allow a rolling rewrap.
use anyhow::{Context as _, Result, ensure};
use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use mcp_ozon_client::seller_oauth::{OAuthError, TokenStore};
use sha2::{Digest as _, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Read as _, Write as _},
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};
use zeroize::{Zeroize as _, Zeroizing};

pub(super) const MAX_RECORD: usize = 8 * 1024 * 1024;
const NONCE: usize = 12;
type RecordBytes = Zeroizing<Vec<u8>>;

fn sealed_limit() -> usize {
    NONCE + MAX_RECORD + AES_256_GCM.tag_len()
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Location<'a> {
    pub(super) tenant: &'a str,
    pub(super) dir: &'a Path,
    pub(super) key_file: &'a Path,
}

/// Precomputed on-disk coordinates and AEAD AAD for a hot vault slot.
pub(super) struct SlotSpec {
    name: Box<str>,
    path: PathBuf,
    aad: Box<str>,
}

pub(super) struct WriterLease {
    _lock: File,
    dir_fd: File,
}

/// Only a `Vault<WriterLease>` has the exclusive writer lease. A snapshot can only read.
pub(super) struct Vault<Lease = WriterLease> {
    tenant: String,
    dir: PathBuf,
    keys: Vec<LessSafeKey>,
    token_generation: AtomicU64,
    lease: Lease,
}
fn private(path: &Path, directory: bool) -> Result<fs::Metadata> {
    let metadata = fs::symlink_metadata(path)?;
    ensure!(
        (if directory {
            metadata.is_dir()
        } else {
            metadata.is_file()
        }) && metadata.permissions().mode().trailing_zeros() >= 6,
        "expected private, non-symlink tenant state (0700) or key file (0600)"
    );
    Ok(metadata)
}

pub(super) fn secret_bytes(path: &Path, max: usize) -> Result<RecordBytes> {
    private(path, false)?;
    read_bytes(&File::open(path)?, max)
}

fn read_bytes(file: &File, max: usize) -> Result<RecordBytes> {
    let len = usize::try_from(file.metadata()?.len())?;
    ensure!((1..=max).contains(&len), "invalid secret length");
    // Reserve the EOF probe too. A concurrent size change must fail without
    // growing the buffer and leaving an unwiped allocation behind.
    let mut bytes = Zeroizing::new(Vec::with_capacity(len + 1));
    file.take((len + 1) as u64).read_to_end(&mut bytes)?;
    ensure!(bytes.len() == len, "secret length changed during read");
    Ok(bytes)
}

impl<Lease> Vault<Lease> {
    fn with_lease(location: Location<'_>, lease: Lease) -> Result<Self> {
        let Location {
            tenant,
            dir,
            key_file,
        } = location;
        private(dir, true)?;
        ensure!(
            dir.file_name().and_then(|s| s.to_str()) == Some(tenant),
            "state directory must end with the tenant identifier"
        );
        ensure!(
            !key_file.canonicalize()?.starts_with(dir.canonicalize()?),
            "mount the master key separately"
        );
        let bytes = secret_bytes(key_file, 1024)?;
        let mut keys = Vec::new();
        for line in std::str::from_utf8(&bytes)
            .context("invalid key file")?
            .lines()
        {
            let raw = Zeroizing::new(STANDARD.decode(line).ok().context("invalid base64 key")?);
            let key = UnboundKey::new(&AES_256_GCM, &raw)
                .ok()
                .context("expected a 256-bit key")?;
            keys.push(LessSafeKey::new(key));
        }
        ensure!((1..=4).contains(&keys.len()), "expected one to four keys");
        Ok(Self {
            tenant: tenant.to_owned(),
            dir: dir.to_owned(),
            keys,
            token_generation: AtomicU64::new(1),
            lease,
        })
    }
    fn aad(&self, name: &str) -> String {
        format!("marketplace-v1/{}/{name}", self.tenant)
    }
    pub(super) fn dir(&self) -> &Path {
        &self.dir
    }
    fn unseal(&self, name: &str) -> Result<RecordBytes> {
        let record = secret_bytes(&self.dir.join(name), sealed_limit())?;
        self.decrypt(name, &record)
    }
    fn decrypt(&self, name: &str, record: &[u8]) -> Result<RecordBytes> {
        let (prefix, data) = record.split_at_checked(NONCE).context("truncated record")?;
        let nonce: [u8; NONCE] = prefix.try_into()?;
        let aad = self.aad(name);
        let mut plain = Zeroizing::new(vec![0; data.len()]);
        for key in &self.keys {
            // A failed in-place open may overwrite the output. Each key must
            // see the original ciphertext and tag in the same scratch buffer.
            plain.copy_from_slice(data);
            if let Ok(bytes) = key.open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad.as_bytes()),
                &mut plain,
            ) {
                let length = bytes.len();
                plain.truncate(length);
                return Ok(plain);
            }
        }
        anyhow::bail!("record authentication failed")
    }
    pub(super) fn load_bytes(&self, slot: &str) -> Result<Option<RecordBytes>> {
        let name = Vault::name(slot);
        match fs::symlink_metadata(self.dir.join(&name)) {
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
            Ok(_) => self.unseal(&name).map(Some),
        }
    }
}

impl Vault<()> {
    pub(super) fn snapshot(location: Location<'_>) -> Result<Self> {
        Self::with_lease(location, ())
    }

    /// A publication has a fresh inode per worker. Only its publisher ever
    /// locks it exclusively. Probe the same descriptor around the ledger read:
    /// if the worker exited, even a fast restart cannot revive that lock.
    pub(super) fn with_publication<T>(
        &self,
        slot: &str,
        read: impl FnOnce() -> Result<T>,
    ) -> Result<(T, Option<RecordBytes>)> {
        let name = Vault::name(slot);
        let path = self.dir.join(&name);
        if !path.try_exists()? {
            return Ok((read()?, None));
        }
        private(&path, false)?;
        let file = File::open(path)?;
        let live = || match file.try_lock_shared() {
            Ok(()) => Ok(false),
            Err(fs::TryLockError::WouldBlock) => Ok(true),
            Err(fs::TryLockError::Error(error)) => Err(error),
        };
        if !live()? {
            drop(file);
            return Ok((read()?, None));
        }
        let bytes = self.decrypt(&name, &read_bytes(&file, sealed_limit())?)?;
        let data = read()?;
        Ok((data, live()?.then_some(bytes)))
    }
}

impl Vault {
    fn name(slot: &str) -> String {
        let id = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(Sha256::digest(slot.as_bytes()));
        format!("{id}.sealed")
    }
    pub(super) fn slot_spec(&self, slot: &str) -> SlotSpec {
        let name = Self::name(slot);
        let path = self.dir.join(&name);
        let aad = self.aad(&name);
        SlotSpec {
            name: name.into_boxed_str(),
            path,
            aad: aad.into_boxed_str(),
        }
    }

    /// Metadata only. A complete authenticated read is still required on open.
    pub(super) fn record_size_spec(spec: &SlotSpec) -> Result<usize> {
        let metadata = private(&spec.path, false)?;
        let len = usize::try_from(metadata.len())?;
        let overhead = NONCE + AES_256_GCM.tag_len();
        ensure!(
            len > overhead && len <= sealed_limit(),
            "invalid record size"
        );
        Ok(len - overhead)
    }

    pub(super) fn open(location: Location<'_>) -> Result<Self> {
        Self::try_open(location)?.context("tenant is already in use; stop its worker first")
    }

    /// Only contention is retryable. Never replace or delete a held lock.
    pub(super) fn try_open(location: Location<'_>) -> Result<Option<Self>> {
        private(location.dir, true)?;
        let lease = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(location.dir.join("worker.lock"))?;
        match lease.try_lock() {
            Ok(()) => {
                let dir_fd = File::open(location.dir)?;
                Self::with_lease(
                    location,
                    WriterLease {
                        _lock: lease,
                        dir_fd,
                    },
                )
                .map(Some)
            }
            Err(fs::TryLockError::WouldBlock) => Ok(None),
            Err(fs::TryLockError::Error(err)) => Err(err.into()),
        }
    }
    fn seal(&self, name: &str, value: &[u8], publish: bool) -> Result<File> {
        ensure!(
            !value.is_empty() && value.len() <= MAX_RECORD,
            "invalid record size"
        );
        let mut buf = Zeroizing::new(Vec::with_capacity(value.len() + AES_256_GCM.tag_len()));
        buf.extend_from_slice(value);
        let aad = self.aad(name);
        let target = self.dir.join(name);
        self.seal_in_place(name, &target, &aad, &mut buf, publish)
    }

    /// Encrypts `buf` in place (overwriting plaintext with ciphertext + tag)
    /// and atomically commits it with `fsync` of both file and directory.
    pub(super) fn put_spec_in_place(
        &self,
        spec: &SlotSpec,
        buf: &mut Zeroizing<Vec<u8>>,
    ) -> Result<()> {
        let res = self
            .seal_in_place(&spec.name, &spec.path, &spec.aad, buf, false)
            .map(drop);
        self.token_generation.fetch_add(1, Ordering::AcqRel);
        res
    }

    fn seal_in_place(
        &self,
        name: &str,
        target: &Path,
        aad: &str,
        buf: &mut Zeroizing<Vec<u8>>,
        publish: bool,
    ) -> Result<File> {
        ensure!(
            !buf.is_empty() && buf.len() <= MAX_RECORD,
            "invalid record size"
        );
        let mut nonce = [0; NONCE];
        getrandom::fill(&mut nonce)
            .ok()
            .context("nonce generation failed")?;
        self.keys[0]
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad.as_bytes()),
                &mut **buf,
            )
            .ok()
            .context("record encryption failed")?;
        let suffix = getrandom::u64().ok().context("randomness unavailable")?;
        let mut temp = self.dir.as_os_str().to_os_string();
        temp.push("/.");
        temp.push(name);
        temp.push(".");
        let mut digits = [0_u8; 20];
        let temp_suffix = format_u64(suffix, &mut digits);
        temp.push(temp_suffix);
        let temp = PathBuf::from(temp);
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&temp)?;
        let result = (|| -> Result<()> {
            // Lock the private inode before it becomes visible. A snapshot
            // reader probing an old publication can never delay startup.
            if publish {
                file.try_lock()?;
            }
            file.write_all(&nonce)?;
            file.write_all(buf)?;
            file.sync_all()?;
            fs::rename(&temp, target)?;
            self.lease.dir_fd.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temp);
        }
        result?;
        Ok(file)
    }
    pub(super) fn put(&self, slot: &str, value: &[u8]) -> Result<()> {
        let res = self.seal(&Self::name(slot), value, false).map(drop);
        self.token_generation.fetch_add(1, Ordering::AcqRel);
        res
    }
    pub(super) fn publish(&self, slot: &str, value: &[u8]) -> Result<File> {
        self.seal(&Self::name(slot), value, true)
    }
    pub(super) fn remove(&self, slot: &str) -> Result<()> {
        let res = match fs::remove_file(self.dir.join(Self::name(slot))) {
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
            Ok(()) => Ok(self.lease.dir_fd.sync_all()?),
        };
        self.token_generation.fetch_add(1, Ordering::AcqRel);
        res
    }
    pub(super) fn rewrap(&self) -> Result<()> {
        for entry in fs::read_dir(&self.dir)? {
            let name = entry?.file_name();
            if let Some(record) = name.to_str().filter(|s| s.ends_with(".sealed")) {
                self.seal(record, &self.unseal(record)?, false)?;
            }
        }
        self.token_generation.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }
}

fn format_u64(mut value: u64, out: &mut [u8; 20]) -> &str {
    let mut pos = out.len();
    loop {
        pos -= 1;
        out[pos] = b'0' + u8::try_from(value % 10).unwrap_or(0);
        value /= 10;
        if value == 0 {
            break;
        }
    }
    // SAFETY-free ASCII decimal slice.
    std::str::from_utf8(&out[pos..]).unwrap_or("0")
}

/// Transfer the plaintext allocation to its new owner, erasing rejected input.
pub(super) fn secret_string(mut bytes: Zeroizing<Vec<u8>>) -> Result<String> {
    String::from_utf8(std::mem::take(&mut *bytes)).map_err(|error| {
        error.into_bytes().zeroize();
        anyhow::anyhow!("invalid UTF-8 in tenant secret")
    })
}

impl TokenStore for Vault {
    fn load(&self, key: &str) -> Result<Option<String>, OAuthError> {
        let data = self
            .load_bytes(&format!("ozon/{key}"))
            .map_err(|_| OAuthError::Storage)?;
        data.map(secret_string)
            .transpose()
            .map_err(|_| OAuthError::Storage)
    }
    fn save(&self, key: &str, value: Option<&str>) -> Result<(), OAuthError> {
        let name = format!("ozon/{key}");
        value
            .map_or_else(
                || self.remove(&name),
                |data| self.put(&name, data.as_bytes()),
            )
            .map_err(|_| OAuthError::Storage)
    }
    fn version(&self, _key: &str) -> Option<u64> {
        Some(self.token_generation.load(Ordering::Acquire))
    }
}

#[cfg(test)]
pub(super) mod tests;
