// SPDX-License-Identifier: AGPL-3.0-or-later
//! Helpers shared by the unit tests.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// A private (0700) directory under the system temp dir, removed with its contents on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new(name: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("hallpass-{name}-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        crate::secrets::ensure_private_dir(&dir).expect("a temp dir");
        Self(dir)
    }

    /// Where a test keeps its `state.db`; `Store::open` creates the file.
    pub fn db(&self) -> PathBuf {
        self.0.join("state.db")
    }
}

impl std::ops::Deref for TempDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
