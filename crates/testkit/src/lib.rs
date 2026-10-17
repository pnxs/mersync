//! Shared helpers for tests and benchmarks; not part of the published API.
mod http;
pub use http::{HttpServer, Request, Response, Stream};
use mersync_core::Id;
use mersync_store::{Store, pack_url};
use std::{
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
};

/// Deterministic pseudo-random bytes (xorshift64) for fixtures.
pub fn pseudo_random(seed: u64, n: usize) -> Vec<u8> {
    let mut s = seed;
    (0..n)
        .map(|_| {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            s as u8
        })
        .collect()
}

/// Overwrite the start of a stored object in place, simulating store corruption.
/// Returns the bytes that were replaced, so a test can restore them.
pub fn overwrite(store: &Store, id: Id, bytes: &[u8]) -> Vec<u8> {
    let loc = store.locate(id).unwrap().expect("object is stored");
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(store.root.join(pack_url(loc.pack, "pack")))
        .unwrap();
    let mut old = vec![0; bytes.len()];
    file.read_exact_at(&mut old, loc.offset).unwrap();
    file.write_all_at(bytes, loc.offset).unwrap();
    old
}

/// Run the ignored test `name` of the current test binary in a subprocess, passing
/// `root` in the environment variable `var`, and return its exit code. The test uses
/// `crash_worker_root(var)` to find `root` and can exit abruptly to simulate a crash.
pub fn run_crash_worker(name: &str, var: &str, root: &Path) -> Option<i32> {
    std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--ignored"])
        .env(var, root)
        .status()
        .unwrap()
        .code()
}

/// The root passed by `run_crash_worker`, or `None` when the worker test is run directly.
pub fn crash_worker_root(var: &str) -> Option<PathBuf> {
    std::env::var_os(var).map(PathBuf::from)
}
