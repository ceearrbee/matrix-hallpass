// SPDX-License-Identifier: AGPL-3.0-or-later
//! Secret files and private state files.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use zeroize::Zeroizing;

const MAX_SECRET_LEN: u64 = 4096;

/// Where a secret lives: the configured path, else `$CREDENTIALS_DIRECTORY/<name>`.
pub fn locate(configured: Option<&Path>, name: &str) -> Option<PathBuf> {
    configured
        .map(Path::to_path_buf)
        .or_else(|| std::env::var_os("CREDENTIALS_DIRECTORY").map(|d| PathBuf::from(d).join(name)))
}

fn from_credentials_dir(path: &Path) -> bool {
    std::env::var_os("CREDENTIALS_DIRECTORY").is_some_and(|d| path.parent() == Some(Path::new(&d)))
}

/// Current process UID via safe Unix metadata on `/proc/self` (Linux).
pub fn current_uid() -> io::Result<u32> {
    #[cfg(target_os = "linux")]
    {
        fs::metadata("/proc/self").map(|m| m.uid())
    }
    #[cfg(not(target_os = "linux"))]
    {
        Err(io::Error::new(io::ErrorKind::Unsupported, "process uid lookup unsupported"))
    }
}

/// Reject a file or directory not owned by this process's UID.
fn check_owner(path: &Path, meta: &fs::Metadata) -> io::Result<()> {
    match current_uid() {
        Ok(uid) if meta.uid() != uid => {
            Err(io::Error::other(format!("{} is owned by uid {}, expected {uid}", path.display(), meta.uid())))
        }
        _ => Ok(()),
    }
}

/// Reject files that have group or world permissions.
pub fn check_perms(path: &Path, mode: u32) -> anyhow::Result<()> {
    if mode & 0o077 != 0 {
        anyhow::bail!(
            "secret {} is accessible by other users (mode {:o}); group/other permissions must be 0 (e.g. 0600 or 0400)",
            path.display(),
            mode & 0o777
        );
    }
    Ok(())
}

/// Read a secret file. It must be a regular file with mode 0600, and
/// small. The trailing newline is dropped. The returned buffer zeroes on drop.
pub fn read(path: &Path) -> anyhow::Result<Zeroizing<String>> {
    // Open first and check what was opened, so the file cannot be swapped between
    // the check and the read.
    let file = File::open(path).map_err(|e| anyhow::anyhow!("secret {}: {e}", path.display()))?;
    let meta = file.metadata().map_err(|e| anyhow::anyhow!("secret {}: {e}", path.display()))?;
    if !meta.is_file() {
        anyhow::bail!("secret {} is not a regular file", path.display());
    }
    // systemd credentials may be root-owned and shared with the service by an ACL,
    // which shows as group read (0440). Nothing else is relaxed.
    let mode = meta.permissions().mode();
    if from_credentials_dir(path) && meta.uid() == 0 {
        check_perms(path, mode & !0o040)?;
    } else {
        check_perms(path, mode)?;
        check_owner(path, &meta)?;
    }
    if meta.len() > MAX_SECRET_LEN {
        anyhow::bail!("secret {} is larger than {MAX_SECRET_LEN} bytes", path.display());
    }
    let cap = usize::try_from(meta.len()).unwrap_or(0);
    let mut buf = Zeroizing::new(String::with_capacity(cap));
    file.take(MAX_SECRET_LEN).read_to_string(&mut buf)?;
    let trimmed_len = buf.trim_end_matches(['\n', '\r']).len();
    buf.truncate(trimmed_len);
    if buf.is_empty() {
        anyhow::bail!("secret {} is empty", path.display());
    }
    Ok(buf)
}

/// Create the state directory (0700) or check an existing one is not open to others.
/// A symlink is followed: systemd's `DynamicUser=` state directory is one. The owner
/// check applies to the target.
pub fn ensure_private_dir(path: &Path) -> io::Result<()> {
    let meta = match fs::metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            fs::DirBuilder::new().recursive(true).mode(0o700).create(path)?;
            return Ok(());
        }
        Err(e) => return Err(e),
    };
    if !meta.is_dir() {
        return Err(io::Error::other(format!("{} is not a directory", path.display())));
    }
    check_owner(path, &meta)?;
    if meta.permissions().mode() & 0o002 != 0 {
        return Err(io::Error::other(format!("{} is world-writable", path.display())));
    }
    if meta.permissions().mode() & 0o077 != 0 {
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Create a file as 0600 if missing, or tighten an existing one to 0600.
pub fn ensure_private_file(path: &Path) -> io::Result<()> {
    match OpenOptions::new().write(true).create_new(true).mode(0o600).open(path) {
        Ok(_) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            let meta = fs::symlink_metadata(path)?;
            if !meta.is_file() {
                return Err(io::Error::other(format!("{} is not a regular file", path.display())));
            }
            check_owner(path, &meta)?;
            if meta.permissions().mode() & 0o077 != 0 {
                fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
            }
            Ok(())
        }
        Err(e) => Err(e),
    }
}

fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

/// A sibling temp file path in `dir` for `name`.
fn temp_path(dir: &Path, name: &std::ffi::OsStr) -> PathBuf {
    let pid = std::process::id();
    let nonce = getrandom::u32().unwrap_or(0);
    dir.join(format!(".{}.tmp.{pid}.{nonce:08x}", name.to_string_lossy()))
}

/// Write `data` to a new 0600 temp file in `dir` and fsync it. A failure leaves no file.
fn write_temp(dir: &Path, name: &std::ffi::OsStr, data: &[u8]) -> io::Result<PathBuf> {
    let tmp = temp_path(dir, name);
    let mut f = OpenOptions::new().write(true).create_new(true).mode(0o600).open(&tmp)?;
    if let Err(e) = f.write_all(data).and_then(|()| f.sync_all()) {
        drop(f);
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    Ok(tmp)
}

/// Atomically replace `path` with `data`, mode 0600, durable on return.
pub fn write_private(path: &Path, data: &[u8]) -> io::Result<()> {
    let dir = parent_dir(path);
    let name = path.file_name().ok_or_else(|| io::Error::other("no file name"))?;
    let tmp = write_temp(dir, name, data)?;
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Write a file that must not already exist (a recovery key). A synced temp file is
/// hard-linked into place, so the name appears only with complete data. Without hard
/// links it falls back to an exclusive create, which still never overwrites.
pub fn write_new_private(path: &Path, data: &[u8]) -> io::Result<()> {
    write_new_with(path, data, |from, to| fs::hard_link(from, to))
}

fn write_new_with(path: &Path, data: &[u8], link: impl FnOnce(&Path, &Path) -> io::Result<()>) -> io::Result<()> {
    let dir = parent_dir(path);
    let name = path.file_name().ok_or_else(|| io::Error::other("no file name"))?;
    let tmp = write_temp(dir, name, data)?;
    let linked = link(&tmp, path);
    let _ = fs::remove_file(&tmp);
    match linked {
        Ok(()) => {}
        Err(e) if matches!(e.kind(), io::ErrorKind::Unsupported | io::ErrorKind::PermissionDenied) => {
            create_new_private(path, data)?;
        }
        Err(e) => return Err(e),
    }
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
    Ok(())
}

/// Create `path` exclusively, write and fsync it. A failed write removes the file.
fn create_new_private(path: &Path, data: &[u8]) -> io::Result<()> {
    let mut f = OpenOptions::new().write(true).create_new(true).mode(0o600).open(path)?;
    if let Err(e) = f.write_all(data).and_then(|()| f.sync_all()) {
        drop(f);
        let _ = fs::remove_file(path);
        return Err(e);
    }
    Ok(())
}

/// Delete temp files a crash left behind (a write renames or links them away on success):
/// `.session.json.tmp.*`, and `.recovery-key.tmp.*` once `recovery-key` exists. Before that
/// such a temp file may hold the only copy of a new key, so it stays. Called under the state
/// lock, so no live writer owns one.
fn remove_stale_temps(dir: &Path) {
    let Ok(entries) = fs::read_dir(dir) else { return };
    let key_saved = dir.join("recovery-key").exists();
    for entry in entries.flatten() {
        if !entry.file_type().is_ok_and(|t| t.is_file()) {
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(".recovery-key.tmp.") && !key_saved {
            tracing::warn!(file = %entry.path().display(), "a crash left a recovery key temp file; it may hold the only copy of a new key");
        } else if name.starts_with(".session.json.tmp.") || name.starts_with(".recovery-key.tmp.") {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// Hold `<dir>/lock` for the life of the process: one bot (or setup) per state
/// directory. Two would both kick and notify, and fight over the refresh token.
pub fn lock_state(dir: &Path) -> anyhow::Result<File> {
    use anyhow::Context;
    ensure_private_dir(dir).with_context(|| format!("state directory {}", dir.display()))?;
    let path = dir.join("lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))?;
    let meta = file.metadata().with_context(|| format!("stat {}", path.display()))?;
    check_owner(&path, &meta)?;
    if meta.permissions().mode() & 0o777 != 0o600 {
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    match file.try_lock() {
        Ok(()) => {
            remove_stale_temps(dir);
            Ok(file)
        }
        Err(fs::TryLockError::WouldBlock) => {
            anyhow::bail!("another matrix-hallpass is running with state directory {}", dir.display())
        }
        Err(fs::TryLockError::Error(e)) => Err(e).with_context(|| format!("locking {}", path.display())),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;

    #[test]
    fn lock_state_creates_0600() {
        let d = TempDir::new("secrets");
        let lock_file = lock_state(&d).unwrap();
        let meta = lock_file.metadata().unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        let path = d.join("lock");
        let meta_path = fs::metadata(&path).unwrap();
        assert_eq!(meta_path.permissions().mode() & 0o777, 0o600);
        assert!(lock_state(&d).is_err());
        drop(lock_file);
    }

    #[test]
    fn lock_state_removes_stale_session_temp_files() {
        let d = TempDir::new("secrets");
        for name in [".session.json.tmp.12.00ab12cd", "session.json", ".other.tmp.12.00ab12cd"] {
            fs::write(d.join(name), b"x").unwrap();
        }
        let _lock = lock_state(&d).unwrap();
        assert!(!d.join(".session.json.tmp.12.00ab12cd").exists());
        assert!(d.join("session.json").exists());
        assert!(d.join(".other.tmp.12.00ab12cd").exists());
    }

    /// A temp file from a crash before the key was linked into place may hold its only copy.
    #[test]
    fn lock_state_removes_recovery_key_temps_only_once_the_key_is_saved() {
        let d = TempDir::new("secrets");
        let temp = d.join(".recovery-key.tmp.12.00ab12cd");
        fs::write(&temp, b"key").unwrap();
        drop(lock_state(&d).unwrap());
        assert!(temp.exists(), "no saved key: the temp file is kept");
        fs::write(d.join("recovery-key"), b"key").unwrap();
        let _lock = lock_state(&d).unwrap();
        assert!(!temp.exists());
        assert!(d.join("recovery-key").exists());
    }

    #[test]
    fn secret_permissions_enforced() {
        let d = TempDir::new("secrets");
        let p = d.join("s");
        write_private(&p, b"hunter2\n").unwrap();
        assert_eq!(read(&p).unwrap().as_str(), "hunter2");
        assert!(check_perms(&p, 0o600).is_ok());
        let err = check_perms(&p, 0o640).unwrap_err().to_string();
        assert!(err.contains("group/other permissions must be 0 (e.g. 0600 or 0400)"));
        assert!(check_perms(&p, 0o644).is_err());
        fs::set_permissions(&p, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(read(&p).is_err());
        fs::set_permissions(&p, fs::Permissions::from_mode(0o640)).unwrap();
        assert!(read(&p).is_err());
        fs::set_permissions(&p, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(&p, "").unwrap();
        assert!(read(&p).is_err());
        assert!(write_new_private(&p, b"x").is_err());
    }

    #[test]
    fn ensure_private_dir_follows_symlink() {
        // Matches systemd DynamicUser: /var/lib/NAME -> private/NAME.
        let d = TempDir::new("secrets");
        let target_dir = d.join("real_dir");
        fs::create_dir(&target_dir).unwrap();
        fs::set_permissions(&target_dir, fs::Permissions::from_mode(0o750)).unwrap();
        let symlink_path = d.join("symlink_dir");
        std::os::unix::fs::symlink(&target_dir, &symlink_path).unwrap();

        ensure_private_dir(&symlink_path).unwrap();
        assert_eq!(fs::metadata(&target_dir).unwrap().permissions().mode() & 0o777, 0o700);
        lock_state(&symlink_path).unwrap();
    }

    #[test]
    fn ensure_private_dir_rejects_symlink_to_file() {
        let d = TempDir::new("secrets");
        let f = d.join("file");
        fs::write(&f, b"x").unwrap();
        let link = d.join("link");
        std::os::unix::fs::symlink(&f, &link).unwrap();
        assert!(ensure_private_dir(&link).is_err());
    }

    #[test]
    fn ensure_private_dir_tightens_permissions() {
        let d = TempDir::new("secrets");
        let sub = d.join("sub");
        fs::create_dir(&sub).unwrap();

        fs::set_permissions(&sub, fs::Permissions::from_mode(0o750)).unwrap();
        ensure_private_dir(&sub).unwrap();
        assert_eq!(fs::metadata(&sub).unwrap().permissions().mode() & 0o777, 0o700);

        fs::set_permissions(&sub, fs::Permissions::from_mode(0o770)).unwrap();
        ensure_private_dir(&sub).unwrap();
        assert_eq!(fs::metadata(&sub).unwrap().permissions().mode() & 0o777, 0o700);
    }

    struct CleanFile(PathBuf);

    impl Drop for CleanFile {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
        }
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut v: Vec<String> =
            fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
        v.sort();
        v
    }

    #[test]
    fn write_private_removes_its_temp_file_on_error() {
        let d = TempDir::new("secrets");
        // Renaming a file onto a directory fails after the temp file was written.
        let target = d.join("target");
        fs::create_dir(&target).unwrap();
        assert!(write_private(&target, b"x").is_err());
        assert_eq!(names(&d), ["target"]);
    }

    #[test]
    fn write_new_private_never_overwrites_and_leaves_no_temp_file() {
        let d = TempDir::new("secrets");
        let p = d.join("key");
        write_new_private(&p, b"first\n").unwrap();
        assert_eq!(fs::metadata(&p).unwrap().permissions().mode() & 0o777, 0o600);
        let err = write_new_private(&p, b"second\n").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(&p).unwrap(), b"first\n");
        assert_eq!(names(&d), ["key"]);
    }

    /// A filesystem without hard links: the file is made by an exclusive create, still
    /// 0600, still never overwriting, still no temp file left.
    #[test]
    fn write_new_private_falls_back_when_hard_links_are_unsupported() {
        let d = TempDir::new("secrets");
        let p = d.join("key");
        let no_links = |_: &Path, _: &Path| Err(io::Error::from(io::ErrorKind::Unsupported));
        write_new_with(&p, b"first\n", no_links).unwrap();
        assert_eq!(fs::read(&p).unwrap(), b"first\n");
        assert_eq!(fs::metadata(&p).unwrap().permissions().mode() & 0o777, 0o600);
        let err = write_new_with(&p, b"second\n", no_links).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(&p).unwrap(), b"first\n");
        // EPERM, which some filesystems answer for link(), takes the same way.
        let q = d.join("key2");
        write_new_with(&q, b"x", |_, _| Err(io::Error::from(io::ErrorKind::PermissionDenied))).unwrap();
        assert_eq!(names(&d), ["key", "key2"]);
        // Any other link error is the caller's.
        let err = write_new_with(&d.join("key3"), b"x", |_, _| Err(io::Error::other("boom"))).unwrap_err();
        assert_eq!(err.to_string(), "boom");
        assert_eq!(names(&d), ["key", "key2"]);
    }

    #[test]
    fn write_new_private_in_a_read_only_dir_leaves_nothing() {
        let d = TempDir::new("secrets");
        if current_uid().is_ok_and(|u| u == 0) {
            return; // root ignores directory permissions
        }
        let ro = d.join("ro");
        fs::create_dir(&ro).unwrap();
        fs::set_permissions(&ro, fs::Permissions::from_mode(0o500)).unwrap();
        assert!(write_new_private(&ro.join("key"), b"k\n").is_err());
        fs::set_permissions(&ro, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(names(&ro).is_empty());
    }

    #[test]
    fn write_private_relative_path() {
        let path = PathBuf::from(format!(".test_rel_{}.tmp", std::process::id()));
        let _guard = CleanFile(path.clone());
        write_private(&path, b"hunter2\n").unwrap();
        assert_eq!(read(&path).unwrap().as_str(), "hunter2");
    }
}
