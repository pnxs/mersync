use mersync_core::{Id, Kind, Object, Params, Result, invalid};
use mersync_publisher::publish;
use mersync_store::{Store, atomic_write};
use mersync_sync::{
    active_root, export_incremental, sync_snapshot,
    tree::{self, Directory, Operation},
    verify_tree,
};
use mersync_transport::Source;
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

fn setup() -> (tempfile::TempDir, PathBuf, Store) {
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    fs::create_dir_all(src.join("stable")).unwrap();
    fs::write(src.join("stable/a"), b"unchanged").unwrap();
    fs::write(src.join("changed"), b"old").unwrap();
    fs::write(src.join("removed"), b"delete").unwrap();
    let store = Store::new(t.path().join("repo")).unwrap();
    (t, src, store)
}
fn publish_root(src: &Path, s: &Store) -> Id {
    publish(src, s, Params::default(), false).unwrap()
}
fn changes(s: &mut Store, from: Id, to: Id) -> Vec<tree::Change> {
    let mut out = vec![];
    tree::diff(s, from, to, |c| {
        out.push(c);
        Ok(())
    })
    .unwrap();
    out
}
fn child(s: &mut Store, root: Id, name: &str) -> Id {
    let (root, _) = tree::snapshot(s, root).unwrap();
    let mut d = Directory::new(s, root).unwrap();
    while let Some(e) = d.next(s).unwrap() {
        if e.name == name {
            return e.id;
        }
    }
    panic!("missing child")
}

#[test]
fn a_b_c_direct_sync_rollback_and_verify() {
    let (t, src, mut s) = setup();
    let a = publish_root(&src, &s);
    fs::write(src.join("changed"), b"new").unwrap();
    fs::remove_file(src.join("removed")).unwrap();
    fs::create_dir(src.join("empty")).unwrap();
    let b = publish_root(&src, &s);
    fs::write(src.join("added"), b"C").unwrap();
    let c = publish_root(&src, &s);
    let output = t.path().join("output");
    let state = output.join(".mersync");
    sync_snapshot(&mut s, a, &state, &output).unwrap();
    sync_snapshot(&mut s, c, &state, &output).unwrap();
    assert_eq!(active_root(&output).unwrap(), Some(c));
    assert_eq!(fs::read(output.join("changed")).unwrap(), b"new");
    assert!(!output.join("removed").exists());
    assert!(output.join("empty").is_dir());
    assert!(!output.join("generations").exists());
    verify_tree(&mut s, c, &output.canonicalize().unwrap()).unwrap();
    sync_snapshot(&mut s, b, &state, &output).unwrap();
    assert!(!output.join("added").exists());
    sync_snapshot(&mut s, a, &state, &output).unwrap();
    assert_eq!(fs::read(output.join("changed")).unwrap(), b"old");
    assert!(sync_snapshot(&mut s, a, &state, &output).unwrap().unchanged);
    fs::write(output.join("extra"), b"external").unwrap();
    assert!(verify_tree(&mut s, a, &output.canonicalize().unwrap()).is_err());
    fs::remove_file(output.join("extra")).unwrap();
    fs::write(output.join("changed"), b"bad").unwrap();
    assert!(verify_tree(&mut s, a, &output.canonicalize().unwrap()).is_err());
}

#[test]
fn preserves_source_hardlinks_and_handles_split_join_removal_and_rollback() {
    use std::os::unix::fs::MetadataExt;
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    let output = t.path().join("output");
    let state = output.join(".mersync");
    fs::create_dir_all(src.join("dir")).unwrap();
    let bytes = vec![7; 2 * 1024 * 1024];
    fs::write(src.join("a"), &bytes).unwrap();
    fs::hard_link(src.join("a"), src.join("dir/b")).unwrap();
    fs::write(src.join("copy"), &bytes).unwrap();
    fs::write(src.join("empty-a"), b"").unwrap();
    fs::hard_link(src.join("empty-a"), src.join("empty-b")).unwrap();
    fs::write(t.path().join("external"), &bytes).unwrap();
    fs::hard_link(t.path().join("external"), src.join("external-only")).unwrap();
    let mut store = Store::new(t.path().join("repo")).unwrap();
    let a = publish_root(&src, &store);
    assert!(matches!(
        store.object(a).unwrap(),
        Object::Snapshot {
            hardlinks: true,
            ..
        }
    ));
    let first = sync_snapshot(&mut store, a, &state, &output).unwrap();
    assert_eq!(first.bytes_written, 3 * bytes.len() as u64);
    let inode = |path: &str| {
        let m = fs::metadata(output.join(path)).unwrap();
        (m.dev(), m.ino())
    };
    assert_eq!(inode("a"), inode("dir/b"));
    assert_eq!(inode("empty-a"), inode("empty-b"));
    assert_ne!(inode("a"), inode("copy"));
    assert_ne!(inode("a"), inode("external-only"));
    assert_eq!(fs::metadata(output.join("a")).unwrap().nlink(), 2);
    assert_eq!(
        fs::metadata(output.join("external-only")).unwrap().nlink(),
        1
    );
    verify_tree(&mut store, a, &output).unwrap();

    fs::write(src.join("a"), b"updated").unwrap();
    let b = publish_root(&src, &store);
    let updated = sync_snapshot(&mut store, b, &state, &output).unwrap();
    assert_eq!(updated.bytes_written, 7);
    assert_eq!(inode("a"), inode("dir/b"));
    assert_eq!(fs::read(output.join("dir/b")).unwrap(), b"updated");
    fs::remove_file(src.join("dir/b")).unwrap();
    fs::write(src.join("dir/b"), b"updated").unwrap();
    let split = publish_root(&src, &store);
    let split_changes = changes(&mut store, b, split);
    assert_eq!(
        split_changes
            .iter()
            .filter(|c| c.kind == Kind::File)
            .count(),
        2
    );
    assert!(
        split_changes
            .iter()
            .filter(|c| c.kind == Kind::File)
            .all(|c| c.old == c.new && c.hardlink.is_none())
    );
    sync_snapshot(&mut store, split, &state, &output).unwrap();
    assert_ne!(inode("a"), inode("dir/b"));
    verify_tree(&mut store, split, &output).unwrap();
    fs::remove_file(src.join("dir/b")).unwrap();
    fs::hard_link(src.join("a"), src.join("dir/b")).unwrap();
    let joined = publish_root(&src, &store);
    assert_eq!(joined, b);
    sync_snapshot(&mut store, joined, &state, &output).unwrap();
    assert_eq!(inode("a"), inode("dir/b"));
    fs::remove_file(src.join("a")).unwrap();
    let removed = publish_root(&src, &store);
    sync_snapshot(&mut store, removed, &state, &output).unwrap();
    assert!(!output.join("a").exists());
    assert_eq!(fs::metadata(output.join("dir/b")).unwrap().nlink(), 1);
    sync_snapshot(&mut store, a, &state, &output).unwrap();
    assert_eq!(inode("a"), inode("dir/b"));
    assert_eq!(fs::read(output.join("dir/b")).unwrap(), bytes);
    verify_tree(&mut store, a, &output).unwrap();

    // Same bytes in a copied alias still break the declared relationship.
    fs::remove_file(output.join("dir/b")).unwrap();
    fs::copy(output.join("a"), output.join("dir/b")).unwrap();
    assert!(verify_tree(&mut store, a, &output).is_err());
    fs::remove_file(output.join("dir/b")).unwrap();
    fs::hard_link(output.join("a"), output.join("dir/b")).unwrap();
    fs::remove_file(output.join("copy")).unwrap();
    fs::hard_link(output.join("a"), output.join("copy")).unwrap();
    assert!(verify_tree(&mut store, a, &output).is_err());
}

#[test]
fn incremental_packages_record_topology_only_changes_and_link_payloads() {
    use std::os::unix::fs::MetadataExt;
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    fs::create_dir(&src).unwrap();
    fs::write(src.join("a"), b"same").unwrap();
    fs::write(src.join("b"), b"same").unwrap();
    fs::write(src.join("c"), b"same").unwrap();
    let mut store = Store::new(t.path().join("repo")).unwrap();
    let baseline = publish_root(&src, &store);
    for name in ["b", "c"] {
        fs::remove_file(src.join(name)).unwrap();
        fs::hard_link(src.join("a"), src.join(name)).unwrap();
    }
    let linked = publish_root(&src, &store);
    let state = t.path().join("state");
    let package = t.path().join("package");
    let report = package.join("changes.json");
    let result =
        export_incremental(&mut store, baseline, linked, &state, &package, &report).unwrap();
    assert_eq!(result.bytes_written, 4);
    assert_eq!(
        fs::metadata(package.join("files/a")).unwrap().ino(),
        fs::metadata(package.join("files/c")).unwrap().ino()
    );
    let json: serde_json::Value = serde_json::from_slice(&fs::read(&report).unwrap()).unwrap();
    assert_eq!(json["version"], 2);
    assert_eq!(json["changes"].as_array().unwrap().len(), 3);
    assert!(
        json["changes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c["old"] == c["new"] && c["hardlink"] == "a")
    );
    export_incremental(&mut store, baseline, linked, &state, &package, &report).unwrap();
    fs::remove_file(package.join("files/b")).unwrap();
    fs::copy(package.join("files/a"), package.join("files/b")).unwrap();
    assert!(export_incremental(&mut store, baseline, linked, &state, &package, &report).is_err());
    // An added alias refers to an unchanged anchor without exporting that anchor.
    fs::hard_link(src.join("a"), src.join("d")).unwrap();
    let added = publish_root(&src, &store);
    let package = t.path().join("added-alias");
    let report = package.join("changes.json");
    export_incremental(&mut store, linked, added, &state, &package, &report).unwrap();
    assert!(!package.join("files/a").exists());
    assert_eq!(fs::read(package.join("files/d")).unwrap(), b"same");
    let json: serde_json::Value = serde_json::from_slice(&fs::read(report).unwrap()).unwrap();
    assert_eq!(json["changes"][0]["path"], "d");
    assert_eq!(json["changes"][0]["hardlink"], "a");
}

#[test]
fn hardlinks_cross_directory_pages_and_need_not_visit_the_anchor_first() {
    use std::os::unix::fs::MetadataExt;
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    let output = t.path().join("output");
    fs::create_dir_all(src.join("dir")).unwrap();
    fs::write(src.join("dir/file"), vec![7; 1024]).unwrap();
    fs::hard_link(src.join("dir/file"), src.join("dir-")).unwrap();
    for i in 0..140 {
        fs::hard_link(src.join("dir/file"), src.join(format!("z{i:03}"))).unwrap();
    }
    fs::copy(src.join("dir/file"), src.join("independent")).unwrap();
    let mut store = Store::new(t.path().join("repo")).unwrap();
    let root = publish_root(&src, &store);
    let result = sync_snapshot(&mut store, root, &output.join(".mersync"), &output).unwrap();
    assert_eq!(result.bytes_written, 2048);
    let original = fs::metadata(output.join("dir/file")).unwrap();
    assert_eq!(original.nlink(), 142);
    for path in ["dir-", "z000", "z139"] {
        assert_eq!(
            fs::metadata(output.join(path)).unwrap().ino(),
            original.ino()
        );
    }
    assert_ne!(
        fs::metadata(output.join("independent")).unwrap().ino(),
        original.ino()
    );
    verify_tree(&mut store, root, &output).unwrap();
}
#[test]
fn incremental_files_deletions_empty_dirs_and_kind_changes() {
    let (t, src, mut s) = setup();
    fs::create_dir_all(src.join("gone/nested")).unwrap();
    fs::write(src.join("gone/nested/file"), b"gone").unwrap();
    let a = publish_root(&src, &s);
    fs::remove_dir_all(src.join("gone")).unwrap();
    fs::remove_file(src.join("removed")).unwrap();
    fs::write(src.join("changed"), b"updated").unwrap();
    fs::create_dir(src.join("empty")).unwrap();
    fs::remove_dir_all(src.join("stable")).unwrap();
    fs::write(src.join("stable"), b"now-file").unwrap();
    let b = publish_root(&src, &s);
    let delta = t.path().join("package");
    let report = delta.join("changes.json");
    let state = t.path().join("state");
    let out = export_incremental(&mut s, a, b, &state, &delta, &report).unwrap();
    assert!(out.changes > 5);
    assert_eq!(fs::read(delta.join("files/changed")).unwrap(), b"updated");
    assert_eq!(fs::read(delta.join("files/stable")).unwrap(), b"now-file");
    assert!(delta.join("files/empty").is_dir());
    assert!(!delta.join("files/gone").exists());
    assert!(!state.join("output.json").exists());
    let json: serde_json::Value = serde_json::from_slice(&fs::read(report).unwrap()).unwrap();
    let deleted: BTreeSet<_> = json["changes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["operation"] == "DELETE")
        .map(|c| c["path"].as_str().unwrap())
        .collect();
    assert!(deleted.contains("gone/nested/file"));
    assert!(deleted.contains("gone/nested"));
    assert!(deleted.contains("gone"));
    assert!(deleted.contains("removed"));
    assert!(deleted.contains("stable/a"));
    assert_eq!(
        export_incremental(&mut s, a, b, &state, &delta, &delta.join("changes.json"))
            .unwrap()
            .bytes_written,
        0
    );
    fs::write(delta.join("files/changed"), b"corrupt").unwrap();
    assert!(export_incremental(&mut s, a, b, &state, &delta, &delta.join("changes.json")).is_err());
}
struct Counting {
    store: Store,
    objects: Vec<Id>,
    data_calls: usize,
    fail_data: bool,
}
impl Source for Counting {
    fn object(&mut self, id: Id) -> Result<Object> {
        self.objects.push(id);
        self.store.object(id)
    }
    fn data(&mut self, id: Id, n: u64) -> Result<Vec<u8>> {
        self.data_calls += 1;
        if self.fail_data {
            return Err(invalid("injected interrupted transfer"));
        }
        self.store.data(id, n)
    }
    fn latest(&mut self) -> Result<Id> {
        self.store.latest()
    }
}
#[test]
fn diff_skips_equal_subtrees_and_never_reads_content() {
    let (_t, src, mut store) = setup();
    let a = publish_root(&src, &store);
    let stable = child(&mut store, a, "stable");
    fs::write(src.join("changed"), b"update").unwrap();
    let b = publish_root(&src, &store);
    let mut source = Counting {
        store,
        objects: vec![],
        data_calls: 0,
        fail_data: false,
    };
    let mut records = vec![];
    tree::diff(&mut source, a, b, |c| {
        records.push(c);
        Ok(())
    })
    .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].operation, Operation::Update);
    assert!(!source.objects.contains(&stable));
    assert_eq!(source.data_calls, 0);
    source.objects.clear();
    tree::diff(&mut source, a, a, |_| panic!("no changes")).unwrap();
    assert_eq!(source.objects.len(), 2);
}
#[test]
fn failed_materialization_and_journal_recovery_keep_active_tree() {
    let (t, src, store) = setup();
    let a = publish_root(&src, &store);
    fs::write(src.join("changed"), b"new").unwrap();
    let b = publish_root(&src, &store);
    let mut source = Counting {
        store,
        objects: vec![],
        data_calls: 0,
        fail_data: false,
    };
    let state = t.path().join("state");
    let output = t.path().join("output");
    sync_snapshot(&mut source, a, &state, &output).unwrap();
    source.fail_data = true;
    assert!(sync_snapshot(&mut source, b, &state, &output).is_err());
    assert_eq!(active_root(&output).unwrap(), Some(a));
    assert_eq!(fs::read(output.join("changed")).unwrap(), b"old");
    assert!(state.join("journal.json").exists());
    source.fail_data = false;
    sync_snapshot(&mut source, b, &state, &output).unwrap();
    assert_eq!(active_root(&output).unwrap(), Some(b));
    assert!(!state.join("journal.json").exists());
    atomic_write(
        &state.join("journal.json"),
        format!("{{\"target\":\"{b}\",\"staging\":\".staging-already-renamed\"}}").as_bytes(),
    )
    .unwrap();
    assert!(
        sync_snapshot(&mut source, b, &state, &output)
            .unwrap()
            .unchanged
    );
    assert!(!state.join("journal.json").exists());
}
#[test]
fn corrupted_chunks_and_invalid_branch_totals_fail_before_activation() {
    let (t, src, mut s) = setup();
    let a = publish_root(&src, &s);
    let file = child(&mut s, a, "changed");
    let Object::File {
        tree: Some(root), ..
    } = s.object(file).unwrap()
    else {
        panic!()
    };
    let Object::ChunkListNode { leaves, .. } = s.object(root).unwrap() else {
        panic!()
    };
    fs::write(s.path(leaves[0].id), b"bad").unwrap();
    assert!(sync_snapshot(&mut s, a, &t.path().join("state"), &t.path().join("output")).is_err());
    assert_eq!(active_root(&t.path().join("output")).unwrap(), None);
}
#[test]
fn timestamps_permissions_and_metadata_only_change() {
    use std::os::unix::fs::PermissionsExt;
    let (t, src, mut s) = setup();
    let a = publish(&src, &s, Params::default(), true).unwrap();
    fs::set_permissions(src.join("changed"), fs::Permissions::from_mode(0o755)).unwrap();
    let b = publish(&src, &s, Params::default(), true).unwrap();
    let c = changes(&mut s, a, b);
    assert_eq!(c.iter().filter(|c| c.kind == Kind::File).count(), 1);
    let output = t.path().join("out");
    sync_snapshot(&mut s, b, &t.path().join("state"), &output).unwrap();
    verify_tree(&mut s, b, &output.canonicalize().unwrap()).unwrap();
    assert_eq!(
        fs::metadata(output.join("changed"))
            .unwrap()
            .permissions()
            .mode()
            & 0o111,
        0o111
    );
}
#[test]
fn gc_preserves_retained_roots_and_allows_import_payload_eviction() {
    let (t, src, s) = setup();
    let root = publish_root(&src, &s);
    let orphan = s.put_data(b"orphan").unwrap();
    let dry = mersync_sync::gc::collect(&s, true).unwrap();
    assert!(dry.objects >= 1);
    assert!(s.path(orphan).exists());
    mersync_sync::gc::collect(&s, false).unwrap();
    assert!(!s.path(orphan).exists());
    assert!(s.object(root).is_ok());
    let mut metadata = Store::new(t.path().join("metadata")).unwrap();
    fn copy(s: &Store, m: &Store, id: Id) {
        let obj = s.object(id).unwrap();
        m.put_object(&obj).unwrap();
        match obj {
            Object::Snapshot { root, .. } => copy(s, m, root),
            Object::Directory { entries, pages, .. } => {
                for e in entries {
                    copy(s, m, e.id);
                }
                for p in pages {
                    copy(s, m, p);
                }
            }
            Object::File { tree, .. } => {
                if let Some(t) = tree {
                    copy(s, m, t);
                }
            }
            Object::ChunkListNode { leaves, branches } => {
                for b in branches {
                    copy(s, m, b.id);
                }
                for c in leaves {
                    m.put_data(&s.data(c.id, c.length).unwrap()).unwrap();
                }
            }
        }
    }
    copy(&s, &metadata, root);
    metadata.retain(root, false).unwrap();
    assert!(mersync_sync::gc::collect(&metadata, false).unwrap().objects > 0);
    tree::diff(&mut metadata, root, root, |_| panic!()).unwrap();
}

#[test]
fn malformed_totals_symlinks_and_package_conflicts_are_rejected() {
    let (t, src, mut store) = setup();
    let original = publish_root(&src, &store);
    let chunk = store.put_data(b"abc").unwrap();
    let leaf = store
        .put_object(&Object::ChunkListNode {
            leaves: vec![mersync_core::Chunk {
                id: chunk,
                length: 3,
            }],
            branches: vec![],
        })
        .unwrap();
    let wrong = store
        .put_object(&Object::ChunkListNode {
            leaves: vec![],
            branches: vec![mersync_core::Branch {
                id: leaf,
                bytes: 4,
                chunks: 1,
            }],
        })
        .unwrap();
    assert!(tree::chunks(&mut store, wrong, |_, _, _| Ok(())).is_err());
    let out = t.path().join("out");
    let state = t.path().join("state");
    sync_snapshot(&mut store, original, &state, &out).unwrap();
    let actual = out.canonicalize().unwrap();
    fs::remove_file(actual.join("changed")).unwrap();
    std::os::unix::fs::symlink(src.join("changed"), actual.join("changed")).unwrap();
    assert!(verify_tree(&mut store, original, &actual).is_err());
    fs::write(src.join("changed"), b"new").unwrap();
    let next = publish_root(&src, &store);
    let delta = t.path().join("delta");
    let report = delta.join("changes.json");
    assert!(
        export_incremental(
            &mut store,
            original,
            next,
            &state,
            &delta,
            &delta.join("files/report.json")
        )
        .is_err()
    );
    export_incremental(&mut store, original, next, &state, &delta, &report).unwrap();
    assert!(export_incremental(&mut store, next, original, &state, &delta, &report).is_err());
}

#[test]
#[ignore = "helper subprocess used by process_crash_recovery"]
fn crash_worker() {
    let Some(root) = std::env::var_os("MERSYNC_TEST_CRASH_ROOT") else {
        return;
    };
    let root = PathBuf::from(root);
    let store = Store::new(root.join("repo")).unwrap();
    let target = store.latest().unwrap();
    struct Crash(Store);
    impl Source for Crash {
        fn object(&mut self, id: Id) -> Result<Object> {
            self.0.object(id)
        }
        fn data(&mut self, _: Id, _: u64) -> Result<Vec<u8>> {
            std::process::exit(77)
        }
        fn latest(&mut self) -> Result<Id> {
            self.0.latest()
        }
    }
    sync_snapshot(
        &mut Crash(store),
        target,
        &root.join("state"),
        &root.join("output"),
    )
    .unwrap();
}

#[test]
fn process_crash_recovery() {
    let (t, src, mut store) = setup();
    let a = publish_root(&src, &store);
    let state = t.path().join("state");
    let output = t.path().join("output");
    sync_snapshot(&mut store, a, &state, &output).unwrap();
    fs::write(src.join("changed"), b"after crash").unwrap();
    let b = publish_root(&src, &store);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_worker", "--ignored"])
        .env("MERSYNC_TEST_CRASH_ROOT", t.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(77));
    assert_eq!(active_root(&output).unwrap(), Some(a));
    assert!(state.join("journal.json").exists());
    sync_snapshot(&mut store, b, &state, &output).unwrap();
    assert_eq!(active_root(&output).unwrap(), Some(b));
    verify_tree(&mut store, b, &output.canonicalize().unwrap()).unwrap();
}

#[test]
fn multilevel_chunk_tree_roundtrip_and_offsets() {
    let (t, src, mut store) = setup();
    let bytes: Vec<u8> = (0..20000).map(|i| (i % 251) as u8).collect();
    fs::write(src.join("many-chunks"), &bytes).unwrap();
    let target = publish(
        &src,
        &store,
        Params {
            version: 1,
            min: 1,
            max: 1,
            mask_bits: 1,
        },
        false,
    )
    .unwrap();
    let file = child(&mut store, target, "many-chunks");
    let Object::File {
        tree: Some(root), ..
    } = store.object(file).unwrap()
    else {
        panic!()
    };
    let mut offset = 0;
    let (total, count) = tree::chunks(&mut store, root, |source, id, len| {
        assert_eq!(len, 1);
        assert_eq!(source.data(id, len).unwrap()[0], bytes[offset]);
        offset += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(total, 20000);
    assert_eq!(count, 20000);
    assert_eq!(offset, 20000);
    let output = t.path().join("out");
    sync_snapshot(&mut store, target, &t.path().join("state"), &output).unwrap();
    assert_eq!(fs::read(output.join("many-chunks")).unwrap(), bytes);
}

#[test]
fn gc_handles_partial_import_metadata_and_refuses_pending_snapshots() {
    let t = tempfile::tempdir().unwrap();
    let s = Store::new(t.path()).unwrap();
    let root = s
        .put_object(&Object::Snapshot {
            root: Id([3; 32]),
            params: Params::default(),
            hardlinks: false,
        })
        .unwrap();
    s.retain(root, false).unwrap();
    let orphan = s.put_data(b"unused").unwrap();
    mersync_sync::gc::collect(&s, false).unwrap();
    assert!(!s.path(orphan).exists());
    assert!(s.path(root).exists());
    s.pending(root).unwrap();
    assert!(
        mersync_sync::gc::collect(&s, true)
            .unwrap_err()
            .to_string()
            .contains("unfinished")
    );
    s.clear_pending(root).unwrap();
    mersync_sync::gc::collect(&s, true).unwrap();
}

#[test]
fn damaged_or_interrupted_installs_heal_on_next_sync() {
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    fs::create_dir_all(src.join("dir")).unwrap();
    let big: Vec<u8> = (0..600_000u32).map(|i| (i * 7 % 251) as u8).collect();
    fs::write(src.join("dir/big"), &big).unwrap();
    fs::write(src.join("small"), b"small").unwrap();
    let mut store = Store::new(t.path().join("repo")).unwrap();
    let a = publish(&src, &store, Params::default(), false).unwrap();
    let state = t.path().join("state");
    let output = t.path().join("output");
    sync_snapshot(&mut store, a, &state, &output).unwrap();

    // A truncated file fails the cheap check, so the same target is rebuilt.
    fs::write(output.join("small"), b"sm").unwrap();
    let healed = sync_snapshot(&mut store, a, &state, &output).unwrap();
    assert!(!healed.unchanged);
    verify_tree(&mut store, a, &output).unwrap();

    // Same-size corruption after an interrupted sync is found by the content check.
    let mut damaged = big.clone();
    damaged[1000] ^= 0xff;
    fs::write(output.join("dir/big"), &damaged).unwrap();
    atomic_write(
        &state.join("journal.json"),
        format!(r#"{{"target":"{a}","staging":".staging-interrupted"}}"#).as_bytes(),
    )
    .unwrap();
    fs::create_dir_all(output.join(".mersync/.staging-interrupted")).unwrap();
    sync_snapshot(&mut store, a, &state, &output).unwrap();
    assert_eq!(fs::read(output.join("dir/big")).unwrap(), big);
    assert!(!state.join("journal.json").exists());
    verify_tree(&mut store, a, &output).unwrap();

    // A missing file is rebuilt while moving to a new target.
    fs::write(src.join("small"), b"changed").unwrap();
    let b = publish(&src, &store, Params::default(), false).unwrap();
    fs::remove_file(output.join("dir/big")).unwrap();
    sync_snapshot(&mut store, b, &state, &output).unwrap();
    assert_eq!(active_root(&output).unwrap(), Some(b));
    assert_eq!(fs::read(output.join("dir/big")).unwrap(), big);
    verify_tree(&mut store, b, &output).unwrap();
}
