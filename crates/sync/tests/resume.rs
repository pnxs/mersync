use mersync_core::{Id, Object, Result};
use mersync_store::Store;
use mersync_sync::{active_root, sync_snapshot, verify_tree};
use mersync_transport::{ProgressEvent, Source, TransferMode};
use std::{collections::BTreeSet, fs, path::PathBuf};

struct Tracking {
    store: Store,
    forbidden: BTreeSet<Id>,
    fetched: BTreeSet<Id>,
    resumed: u64,
    modes: Vec<TransferMode>,
    batches: usize,
    crash: Option<PathBuf>,
}
impl Source for Tracking {
    fn object(&mut self, id: Id) -> Result<Object> {
        self.store.object(id)
    }
    fn latest(&mut self) -> Result<Id> {
        self.store.latest()
    }
    fn data(&mut self, id: Id, length: u64) -> Result<Vec<u8>> {
        assert!(
            !self.forbidden.contains(&id),
            "downloaded a previously committed chunk again"
        );
        self.fetched.insert(id);
        self.store.data(id, length)
    }
    fn data_many(&mut self, wanted: &[(Id, u64)]) -> Result<Vec<Vec<u8>>> {
        self.batches += 1;
        if self.batches == 2 && self.crash.is_some() {
            // No destructors or graceful SQLite shutdown: simulate Ctrl-C/kill.
            std::process::exit(77);
        }
        let bytes = wanted
            .iter()
            .map(|&(id, n)| self.data(id, n))
            .collect::<Result<Vec<_>>>()?;
        if let Some(path) = &self.crash {
            fs::write(
                path,
                self.fetched
                    .iter()
                    .map(|id| id.to_string())
                    .collect::<Vec<_>>()
                    .join("\n"),
            )?;
        }
        Ok(bytes)
    }
    fn progress(&mut self, event: ProgressEvent) {
        if let ProgressEvent::Resumed(n) = event {
            self.resumed += n;
        }
    }
    fn transfer_mode(&mut self, mode: TransferMode) -> Result<()> {
        self.modes.push(mode);
        Ok(())
    }
}
fn tracking(root: &std::path::Path) -> Tracking {
    Tracking {
        store: Store::open(root.join("repo")).unwrap(),
        forbidden: BTreeSet::new(),
        fetched: BTreeSet::new(),
        resumed: 0,
        modes: vec![],
        batches: 0,
        crash: None,
    }
}

#[test]
#[ignore = "subprocess helper"]
fn download_crash_worker() {
    let Some(root) = std::env::var_os("MERSYNC_DOWNLOAD_CRASH_ROOT") else {
        return;
    };
    let root = PathBuf::from(root);
    let mut source = tracking(&root);
    source.crash = Some(root.join("downloaded"));
    let target = source.latest().unwrap();
    sync_snapshot(&mut source, target, &root.join("state"), &root.join("out")).unwrap();
    panic!("expected interruption during second batch");
}

#[test]
fn process_restart_reuses_downloads_for_same_or_new_target() {
    let t = tempfile::tempdir().unwrap();
    let root = t.path();
    let src = root.join("src");
    fs::create_dir(&src).unwrap();
    let mut bytes = mersync_testkit::pseudo_random(81, 20 * 1024 * 1024);
    fs::write(src.join("large"), &bytes).unwrap();
    let repo = Store::new(root.join("repo")).unwrap();
    let first = mersync_publisher::publish(&src, &repo, Default::default(), false).unwrap();
    let exit = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "download_crash_worker", "--ignored"])
        .env("MERSYNC_DOWNLOAD_CRASH_ROOT", root)
        .status()
        .unwrap();
    assert_eq!(exit.code(), Some(77));
    assert_eq!(active_root(&root.join("out")).unwrap(), None);
    assert!(root.join("state/journal.json").exists());
    assert!(root.join("state/downloads.db").exists());
    let saved: BTreeSet<Id> = fs::read_to_string(root.join("downloaded"))
        .unwrap()
        .lines()
        .map(|s| s.parse().unwrap())
        .collect();
    assert!(saved.len() > 10);
    // Interrupt the same target again, after consuming the cached first window.
    struct FailRemaining(Tracking);
    impl Source for FailRemaining {
        fn object(&mut self, id: Id) -> Result<Object> {
            self.0.object(id)
        }
        fn latest(&mut self) -> Result<Id> {
            self.0.latest()
        }
        fn data(&mut self, _: Id, _: u64) -> Result<Vec<u8>> {
            Err(mersync_core::invalid("interrupted again"))
        }
        fn progress(&mut self, event: ProgressEvent) {
            self.0.progress(event);
        }
    }
    let mut retry = FailRemaining(tracking(root));
    assert!(sync_snapshot(&mut retry, first, &root.join("state"), &root.join("out")).is_err());
    assert!(retry.0.resumed >= 8 * 1024 * 1024);
    // Latest advances while interrupted. Shared hashes still reuse the old download.
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(src.join("large"), &bytes).unwrap();
    let second = mersync_publisher::publish(&src, &repo, Default::default(), false).unwrap();
    assert_ne!(first, second);
    let mut source = tracking(root);
    source.forbidden = saved;
    sync_snapshot(&mut source, second, &root.join("state"), &root.join("out")).unwrap();
    assert!(source.resumed >= 8 * 1024 * 1024);
    assert!(
        !source.modes.contains(&TransferMode::FullContent),
        "resuming must avoid speculative cold block downloads"
    );
    assert!(!source.fetched.is_empty());
    assert_eq!(fs::read(root.join("out/large")).unwrap(), bytes);
    assert_eq!(active_root(&root.join("out")).unwrap(), Some(second));
    assert!(!root.join("state/downloads.db").exists());
    assert!(!root.join("state/downloads.db-wal").exists());
    assert!(!root.join("state/journal.json").exists());
    verify_tree(&mut source, second, &root.join("out")).unwrap();
}
