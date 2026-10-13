//! Synthetic million-file hierarchy generated a page at a time, without a million-entry allocation.
use mersync_core::{Entry, Id, Kind, Metadata, Object, Params, Result};
use mersync_sync::tree;
use mersync_transport::Source;
/// Encode an integer as a deterministic synthetic object ID.
fn id(n: u64) -> Id {
    let mut b = [0; 32];
    b[..8].copy_from_slice(&n.to_be_bytes());
    Id(b)
}
struct Million {
    requests: u64,
    bytes: u64,
}
impl Source for Million {
    /// Generate requested hierarchy metadata lazily and count metadata requests and encoded bytes.
    fn object(&mut self, hash: Id) -> Result<Object> {
        self.requests += 1;
        let n = u64::from_be_bytes(hash.0[..8].try_into().unwrap());
        let object = match n {
            1 | 2 => Object::Snapshot {
                root: id(n + 2),
                params: Params::default(),
                hardlinks: false,
            },
            3 | 4 => Object::Directory {
                metadata: Metadata::default(),
                entries: vec![],
                pages: (0..8)
                    .map(|p| id(if n == 3 { 1000 + p } else { 2000 + p }))
                    .collect(),
            },
            1000..=1007 | 2000..=2007 => {
                let page = n % 1000;
                let new = n >= 2000;
                let entries = (page * 128..((page + 1) * 128).min(1000))
                    .map(|d| Entry {
                        name: format!("d{d:04}"),
                        kind: Kind::Directory,
                        hardlink: None,
                        id: id(if new && d < 100 { 20000 + d } else { 10000 + d }),
                    })
                    .collect();
                Object::Directory {
                    metadata: Metadata::default(),
                    entries,
                    pages: vec![],
                }
            }
            10000..=10999 | 20000..=20999 => {
                let d = n % 10000;
                let new = n >= 20000;
                Object::Directory {
                    metadata: Metadata::default(),
                    entries: vec![],
                    pages: (0..8)
                        .map(|p| {
                            id(if new && p == 0 {
                                200000 + d * 8 + p
                            } else {
                                100000 + d * 8 + p
                            })
                        })
                        .collect(),
                }
            }
            100000..=107999 | 200000..=207999 => {
                let offset = n % 100000;
                let page = offset % 8;
                let new = n >= 200000;
                let entries = (page * 128..((page + 1) * 128).min(1000))
                    .map(|f| Entry {
                        name: format!("f{f:04}"),
                        kind: Kind::File,
                        hardlink: None,
                        id: id(if new && f == 0 { 999 } else { 888 }),
                    })
                    .collect();
                Object::Directory {
                    metadata: Metadata::default(),
                    entries,
                    pages: vec![],
                }
            }
            999 => Object::File {
                size: 3,
                digest: Id(*mersync_core::file_hasher()
                    .update(b"new")
                    .finalize()
                    .as_bytes()),
                tree: Some(id(777)),
                params: Params::default(),
                metadata: Metadata::default(),
            },
            _ => panic!("unexpected metadata request {n}"),
        };
        self.bytes += object.encode()?.len() as u64;
        Ok(object)
    }
    /// Fail the test if a metadata-only diff requests file contents.
    fn data(&mut self, _: Id, _: u64) -> Result<Vec<u8>> {
        panic!("diff must never download content")
    }
    /// Return the newer synthetic snapshot ID.
    fn latest(&mut self) -> Result<Id> {
        Ok(id(2))
    }
}
/// Check that a million-file diff finds 100 changes within a bounded metadata request budget.
#[test]
fn million_files_change_100_skips_900_unchanged_directories() {
    let mut source = Million {
        requests: 0,
        bytes: 0,
    };
    let start = std::time::Instant::now();
    let mut changes = 0;
    tree::diff(&mut source, id(1), id(2), |c| {
        assert_eq!(c.path, format!("d{changes:04}/f0000"));
        changes += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(changes, 100);
    assert!(source.requests < 2500);
    eprintln!(
        "million-file synthetic diff: metadata_requests={}, metadata_bytes={}, chunk_bytes=0, changes={}, seconds={:.6}",
        source.requests,
        source.bytes,
        changes,
        start.elapsed().as_secs_f64()
    );
}
