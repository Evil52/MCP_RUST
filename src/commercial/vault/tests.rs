use std::os::unix::fs::{DirBuilderExt as _, symlink};

use super::*;

const TEST_TENANT: &str = "north";
const SLOT: &str = "synthetic/slot";
const MESSAGE: &[u8] = b"example for an offline test";

#[test]
fn decoding_reuses_the_decrypted_allocation_and_rejects_bad_utf8() {
    let bytes = Zeroizing::new(MESSAGE.to_vec());
    let allocation = bytes.as_ptr();
    let decoded = Zeroizing::new(secret_string(bytes).unwrap());
    assert_eq!(decoded.as_bytes(), MESSAGE);
    assert_eq!(decoded.as_ptr(), allocation);
    assert!(secret_string(Zeroizing::new(vec![0xff])).is_err());
}

pub(in super::super) struct Fixture {
    root: PathBuf,
    dir: PathBuf,
    key: PathBuf,
}

impl Fixture {
    pub(in super::super) fn new() -> Self {
        let nonce = getrandom::u64().unwrap();
        let root = std::env::temp_dir().join(format!("mcp-fixture-{nonce:x}"));
        let dir = root.join(TEST_TENANT);
        let key = root.join("test-key");
        for path in [&root, &dir] {
            fs::DirBuilder::new().mode(0o700).create(path).unwrap();
        }
        let fixture = Self { root, dir, key };
        fixture.keys(&[1]);
        fixture
    }

    fn keys(&self, bytes: &[u8]) {
        let mut file = OpenOptions::new()
            .write(true)
            .truncate(true)
            .create(true)
            .mode(0o600)
            .open(&self.key)
            .unwrap();
        for byte in bytes {
            writeln!(file, "{}", STANDARD.encode([*byte; 32])).unwrap();
        }
    }

    fn location(&self) -> Location<'_> {
        Location {
            tenant: TEST_TENANT,
            dir: &self.dir,
            key_file: &self.key,
        }
    }

    pub(in super::super) fn open(&self) -> Vault {
        Vault::open(self.location()).unwrap()
    }

    pub(in super::super) fn snapshot(&self) -> Vault<()> {
        Vault::snapshot(self.location()).unwrap()
    }

    pub(in super::super) fn record(&self, slot: &str) -> PathBuf {
        self.dir.join(Vault::name(slot))
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[test]
fn round_trip_and_removal_survive_reopening_without_plaintext_files() {
    let f = Fixture::new();
    let vault = f.open();
    assert!(vault.load_bytes(SLOT).unwrap().is_none());
    assert!(vault.put(SLOT, &[]).is_err());
    vault.put(SLOT, MESSAGE).unwrap();
    let path = f.record(SLOT);
    let sealed = fs::read(&path).unwrap();
    assert!(!sealed.windows(MESSAGE.len()).any(|s| s == MESSAGE));
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    vault.put(SLOT, MESSAGE).unwrap();
    assert_ne!(sealed, fs::read(&path).unwrap());
    drop(vault);
    let reopened = f.open();
    assert_eq!(&**reopened.load_bytes(SLOT).unwrap().unwrap(), MESSAGE);
    reopened.remove(SLOT).unwrap();
    reopened.remove(SLOT).unwrap();
    assert!(reopened.load_bytes(SLOT).unwrap().is_none());
}

#[test]
fn token_storage_is_namespaced_and_rejects_unreadable_values() {
    let f = Fixture::new();
    let vault = f.open();
    vault.put(SLOT, MESSAGE).unwrap();
    assert_eq!(vault.load(SLOT).unwrap(), None);
    vault.save(SLOT, Some("example")).unwrap();
    assert_eq!(vault.load(SLOT).unwrap().as_deref(), Some("example"));
    vault.put(&format!("ozon/{SLOT}"), &[0xff]).unwrap();
    assert!(matches!(vault.load(SLOT), Err(OAuthError::Storage)));
    vault.save(SLOT, None).unwrap();
    assert_eq!(vault.load(SLOT).unwrap(), None);
    assert_eq!(&**vault.load_bytes(SLOT).unwrap().unwrap(), MESSAGE);
}

#[test]
fn rejects_public_files_symlinks_and_keys_inside_state() {
    let f = Fixture::new();
    let fails = || Vault::open(f.location()).is_err();
    fs::set_permissions(&f.dir, fs::Permissions::from_mode(0o750)).unwrap();
    assert!(fails());
    fs::set_permissions(&f.dir, fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(&f.key, fs::Permissions::from_mode(0o640)).unwrap();
    assert!(fails());
    fs::set_permissions(&f.key, fs::Permissions::from_mode(0o600)).unwrap();
    let copy = f.dir.join("master");
    fs::copy(&f.key, &copy).unwrap();
    assert!(
        Vault::open(Location {
            key_file: &copy,
            ..f.location()
        })
        .is_err()
    );
    let link = f.root.join("alias");
    symlink(&f.key, &link).unwrap();
    assert!(
        Vault::open(Location {
            key_file: &link,
            ..f.location()
        })
        .is_err()
    );
    let vault = f.open();
    vault.put(SLOT, MESSAGE).unwrap();
    let path = f.record(SLOT);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(vault.load_bytes(SLOT).is_err());
    fs::remove_file(&path).unwrap();
    symlink(&f.key, &path).unwrap();
    assert!(vault.load_bytes(SLOT).is_err());
}

#[test]
fn corrupted_truncated_and_swapped_records_are_rejected_even_with_shared_master_key() {
    let f = Fixture::new();
    let north = f.open();
    north.put(SLOT, MESSAGE).unwrap();
    let path = f.record(SLOT);
    let south_dir = f.root.join("south");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&south_dir)
        .unwrap();
    let south = Vault::open(Location {
        tenant: "south",
        dir: &south_dir,
        key_file: &f.key,
    })
    .unwrap();
    fs::copy(&path, south_dir.join(Vault::name(SLOT))).unwrap();
    assert!(south.load_bytes(SLOT).is_err());
    fs::copy(&path, f.record("different")).unwrap();
    assert!(north.load_bytes("different").is_err());
    let mut sealed = fs::read(&path).unwrap();
    sealed[NONCE] ^= 1;
    fs::write(&path, &sealed).unwrap();
    assert!(north.load_bytes(SLOT).is_err());
    fs::write(&path, &sealed[..NONCE - 1]).unwrap();
    assert!(north.load_bytes(SLOT).is_err());
    assert!(north.rewrap().is_err());
}

#[test]
fn largest_record_reads_with_bounded_capacity_and_rotates_from_the_last_key() {
    let f = Fixture::new();
    let input = Zeroizing::new(vec![0x5a; MAX_RECORD]);
    f.open().put(SLOT, &input).unwrap();
    let path = f.record(SLOT);
    // V1 stores a 12-byte nonce, the ciphertext and a 16-byte tag.
    let wire_len = MAX_RECORD + 12 + 16;
    let stored = secret_bytes(&path, wire_len).unwrap();
    assert_eq!(stored.len(), wire_len);
    assert!(stored.capacity() <= wire_len + 1);
    drop(stored);

    f.keys(&[4, 3, 2, 1]);
    assert!(f.snapshot().load_bytes(SLOT).unwrap().unwrap().as_slice() == input.as_slice());
    f.open().rewrap().unwrap();
    f.keys(&[4]);
    assert!(f.open().load_bytes(SLOT).unwrap().unwrap().as_slice() == input.as_slice());
    assert_eq!(fs::metadata(&path).unwrap().len(), wire_len as u64);
    f.keys(&[1, 2, 3, 5]);
    assert!(f.open().load_bytes(SLOT).is_err());
}

#[test]
fn first_key_rewraps_all_slots_and_retires_old_key() {
    let f = Fixture::new();
    let vault = f.open();
    vault.put(SLOT, MESSAGE).unwrap();
    vault.save("store", Some("test")).unwrap();
    drop(vault);
    f.keys(&[2]);
    assert!(f.open().load_bytes(SLOT).is_err());
    f.keys(&[2, 1]);
    f.open().rewrap().unwrap();
    f.keys(&[2]);
    let rotated = f.open();
    assert_eq!(&**rotated.load_bytes(SLOT).unwrap().unwrap(), MESSAGE);
    assert_eq!(rotated.load("store").unwrap().as_deref(), Some("test"));
    drop(rotated);
    f.keys(&[1]);
    assert!(f.open().load_bytes(SLOT).is_err());
}

#[test]
fn writer_lock_excludes_a_second_worker_and_invalid_key_files_fail_closed() {
    let f = Fixture::new();
    let vault = f.open();
    let open = || Vault::open(f.location());
    assert!(open().is_err());
    drop(vault);
    assert!(open().is_ok());
    assert!(
        Vault::open(Location {
            tenant: "south",
            ..f.location()
        })
        .is_err()
    );
    f.keys(&[1, 2, 3, 4, 5]);
    assert!(open().is_err());
    for bytes in [b"".as_slice(), b"###", b"AA==", &[0xff], &[42; 1025]] {
        fs::write(&f.key, bytes).unwrap();
        assert!(open().is_err());
    }
}

#[test]
fn a_new_writer_cannot_confirm_a_publication_from_the_previous_writer() {
    let f = Fixture::new();
    let first = f.open();
    let active = first.publish(SLOT, b"before").unwrap();
    let reader = f.snapshot();
    let ((_lease, _next), observed) = reader
        .with_publication(SLOT, || {
            drop(active);
            drop(first);
            let next = f.open();
            let lease = next.publish(SLOT, b"after")?;
            Ok((lease, next))
        })
        .unwrap();
    assert!(observed.is_none());
    let ((), stable) = reader.with_publication(SLOT, || Ok(())).unwrap();
    assert_eq!(&**stable.unwrap(), b"after");
}
