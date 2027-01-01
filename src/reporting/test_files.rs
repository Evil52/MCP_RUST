use std::{
    fs,
    io::Write as _,
    path::{Path, PathBuf},
};

use tempfile::TempDir;

/// The directory must outlive the configuration and its lazy file reads.
pub(super) type Inputs = (TempDir, Vec<(&'static str, String)>);

pub(super) fn file(root: impl AsRef<Path>, label: &str, body: &str) -> PathBuf {
    let path = root.as_ref().join(label);
    let mut options = fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    options
        .open(&path)
        .unwrap()
        .write_all(body.as_bytes())
        .unwrap();
    path
}

pub(super) fn directory(root: &TempDir, label: &str) -> PathBuf {
    let path = root.path().join(label);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
    }
    #[cfg(not(unix))]
    fs::create_dir(&path).unwrap();
    path
}
