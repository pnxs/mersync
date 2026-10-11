//! Shared helpers for tests and benchmarks; not part of the published API.
use mersync_core::Id;
use mersync_store::{Store, pack_url};
use std::os::unix::fs::FileExt;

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
