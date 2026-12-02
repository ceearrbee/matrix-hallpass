// SPDX-License-Identifier: AGPL-3.0-or-later
//! Build facts for `version`: the revision, the target and the compiler.

use std::path::PathBuf;
use std::process::Command;

fn output(cmd: &mut Command) -> Option<String> {
    let out = cmd.output().ok().filter(|o| o.status.success())?;
    Some(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// `HALLPASS_REVISION` if set (container and release builds have no `.git`), else the
/// short commit with `-dirty` for uncommitted changes, else `unknown`.
fn revision() -> String {
    if let Some(r) = std::env::var("HALLPASS_REVISION").ok().filter(|r| !r.trim().is_empty()) {
        return r.trim().to_owned();
    }
    let Some(head) = output(Command::new("git").args(["rev-parse", "--short=12", "HEAD"])) else {
        return "unknown".to_owned();
    };
    let dirty = output(Command::new("git").args(["status", "--porcelain"])).is_some_and(|s| !s.is_empty());
    if dirty { format!("{head}-dirty") } else { head }
}

fn main() {
    println!("cargo:rerun-if-env-changed=HALLPASS_REVISION");
    println!("cargo:rerun-if-changed=build.rs");
    // Edits to the sources change `-dirty`.
    println!("cargo:rerun-if-changed=src");
    // A commit, checkout or `git add` changes one of these; `--git-dir` finds worktrees too.
    if let Some(dir) = output(Command::new("git").args(["rev-parse", "--git-dir"])) {
        let dir = PathBuf::from(dir);
        let mut watch = vec![dir.join("HEAD"), dir.join("index")];
        // The branch HEAD points to may be a loose ref (in the common dir for a worktree) or packed.
        let common =
            output(Command::new("git").args(["rev-parse", "--git-common-dir"])).map_or(dir.clone(), PathBuf::from);
        watch.push(common.join("packed-refs"));
        if let Some(head) = output(Command::new("git").args(["symbolic-ref", "-q", "HEAD"])) {
            watch.push(common.join(head));
        }
        for f in watch.iter().filter(|f| f.exists()) {
            println!("cargo:rerun-if-changed={}", f.display());
        }
    }
    let target = std::env::var("TARGET").unwrap_or_else(|_| "unknown".to_owned());
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_owned());
    let rustc = output(Command::new(rustc).arg("--version")).unwrap_or_else(|| "rustc unknown".to_owned());
    println!("cargo:rustc-env=HALLPASS_BUILD_REVISION={}", revision());
    println!("cargo:rustc-env=HALLPASS_BUILD_TARGET={target}");
    println!("cargo:rustc-env=HALLPASS_BUILD_RUSTC={rustc}");
}
