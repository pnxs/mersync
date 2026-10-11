use super::*;
use mersync_store::parse_ref;
use std::{
    collections::BTreeMap,
    io::{Seek, SeekFrom},
};

/// Per-run staging state: the first staged member of each hardlink group, and
/// whether the installed tree is untrusted and must be rebuilt rather than linked.
#[derive(Default)]
pub(super) struct MaterializedLinks {
    groups: BTreeMap<String, (Id, PathBuf)>,
    heal: bool,
}
impl MaterializedLinks {
    pub(super) fn link(&self, anchor: Option<&str>, id: Id, path: &Path) -> Result<bool> {
        if let Some((expected, first)) = anchor.and_then(|a| self.groups.get(a)) {
            if *expected != id {
                return Err(invalid("hardlink group has inconsistent file objects"));
            }
            ensure_dir(path.parent().unwrap())?;
            fs::hard_link(first, path)?;
            return Ok(true);
        }
        Ok(false)
    }
    pub(super) fn remember(&mut self, anchor: Option<&str>, id: Id, path: &Path) {
        if let Some(anchor) = anchor {
            self.groups
                .entry(anchor.to_owned())
                .or_insert((id, path.to_owned()));
        }
    }
}

pub fn active_root(output: &Path) -> Result<Option<Id>> {
    let pointer = output.join(".mersync/root");
    if pointer.exists() {
        return Ok(Some(parse_ref(&bounded_read(&pointer, 65)?)?));
    }
    legacy_root(output)
}

fn legacy_root(output: &Path) -> Result<Option<Id>> {
    let target = match fs::read_link(output.join("active")) {
        Ok(p) => p,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        // An ordinary user file named active is not a snapshot pointer.
        Err(e) if e.raw_os_error() == Some(22) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut c = target.components();
    if c.next() != Some(Component::Normal(std::ffi::OsStr::new("generations"))) {
        return Err(invalid("invalid legacy active pointer"));
    }
    let Some(Component::Normal(hash)) = c.next() else {
        return Err(invalid("invalid legacy active pointer"));
    };
    if c.next().is_some() {
        return Err(invalid("invalid legacy active pointer"));
    }
    Ok(Some(
        hash.to_str()
            .ok_or_else(|| invalid("invalid active hash"))?
            .parse()?,
    ))
}

#[derive(Default, serde::Serialize, serde::Deserialize, PartialEq)]
enum Phase {
    #[default]
    Preparing,
    Installing,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Journal {
    target: Id,
    staging: String,
    #[serde(default)]
    previous: Option<Id>,
    #[serde(default)]
    legacy: bool,
    #[serde(default)]
    phase: Phase,
}

#[derive(Debug, serde::Serialize)]
pub struct SyncResult {
    pub target: Id,
    pub previous: Option<Id>,
    pub bytes_written: u64,
    pub changed_files: u64,
    pub unchanged: bool,
}

fn validate_root(source: &mut dyn Source, root: Id) -> Result<()> {
    let mut d = Directory::new(source, root)?;
    while let Some(e) = d.next(source)? {
        if e.name == ".mersync" {
            return Err(invalid("snapshot root contains reserved .mersync entry"));
        }
    }
    Ok(())
}

struct ReuseSource<'a> {
    source: &'a mut dyn Source,
    file: File,
    chunks: BTreeMap<Id, (u64, u64)>,
}
impl Source for ReuseSource<'_> {
    fn object(&mut self, id: Id) -> Result<Object> {
        self.source.object(id)
    }
    fn latest(&mut self) -> Result<Id> {
        self.source.latest()
    }
    fn data(&mut self, id: Id, length: u64) -> Result<Vec<u8>> {
        if let Some(b) = self.local(id, length)? {
            return Ok(b);
        }
        self.source.data(id, length)
    }
    fn data_many(&mut self, wanted: &[(Id, u64)]) -> Result<Vec<Vec<u8>>> {
        let mut out = vec![Vec::new(); wanted.len()];
        let mut missing = vec![];
        for (i, &(id, length)) in wanted.iter().enumerate() {
            match self.local(id, length)? {
                Some(b) => out[i] = b,
                None => missing.push(i),
            }
        }
        let fetched = self
            .source
            .data_many(&missing.iter().map(|&i| wanted[i]).collect::<Vec<_>>())?;
        for (i, b) in missing.into_iter().zip(fetched) {
            out[i] = b;
        }
        Ok(out)
    }
}
impl ReuseSource<'_> {
    /// A chunk read back from the installed predecessor, if it still verifies.
    fn local(&mut self, id: Id, length: u64) -> Result<Option<Vec<u8>>> {
        if let Some(&(offset, n)) = self.chunks.get(&id)
            && n == length
        {
            let mut b = vec![0; length as usize];
            self.file.seek(SeekFrom::Start(offset))?;
            // A damaged predecessor may be short; such chunks are downloaded instead.
            if self.file.read_exact(&mut b).is_ok() && mersync_core::data_id(&b) == id {
                self.source.reused_data();
                return Ok(Some(b));
            }
        }
        Ok(None)
    }
}

pub(super) fn materialize_reusing_file(
    source: &mut dyn Source,
    id: Id,
    old: Option<Id>,
    original: &Path,
    path: &Path,
) -> Result<u64> {
    let Some(old) = old else {
        return materialize_file(source, id, path);
    };
    let (_, _, tree, _) = file_object(source, old)?;
    let mut chunks = BTreeMap::new();
    if let Some(tree) = tree {
        let mut offset = 0u64;
        tree::chunks(source, tree, |_, id, length| {
            chunks.entry(id).or_insert((offset, length));
            offset = offset
                .checked_add(length)
                .ok_or_else(|| invalid("chunk offset overflow"))?;
            Ok(())
        })?;
    }
    // A missing or replaced predecessor (e.g. after an interrupted sync) is rebuilt
    // from the source alone.
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(0x20000)
        .open(original)
    {
        Ok(file) if file.metadata()?.is_file() => file,
        _ => return materialize_file(source, id, path),
    };
    materialize_file(
        &mut ReuseSource {
            source,
            file,
            chunks,
        },
        id,
        path,
    )
}

fn stage_dir(
    source: &mut dyn Source,
    id: Id,
    old: Option<Id>,
    original: &Path,
    stage: &Path,
    depth: usize,
    links: &mut MaterializedLinks,
) -> Result<u64> {
    if depth > MAX_DEPTH {
        return Err(invalid("tree depth limit"));
    }
    ensure_dir(stage)?;
    let mut new_dir = Directory::new(source, id)?;
    let mut old_dir = old.map(|id| Directory::new(source, id)).transpose()?;
    let mut old_entry = match &mut old_dir {
        Some(d) => d.next(source)?,
        None => None,
    };
    let mut bytes = 0u64;
    while let Some(e) = new_dir.next(source)? {
        while old_entry.as_ref().is_some_and(|o| o.name < e.name) {
            old_entry = old_dir.as_mut().unwrap().next(source)?;
        }
        let old_entry = old_entry
            .as_ref()
            .filter(|o| o.name == e.name && o.kind == e.kind)
            .cloned();
        let old = old_entry.as_ref().map(|o| o.id);
        let p = stage.join(&e.name);
        let original = original.join(&e.name);
        let written = match e.kind {
            Kind::Directory => stage_dir(source, e.id, old, &original, &p, depth + 1, links)?,
            Kind::File if links.link(e.hardlink.as_deref(), e.id, &p)? => 0,
            // An untrusted installed tree is rebuilt, reusing its chunks that still verify.
            Kind::File
                if !links.heal
                    && old == Some(e.id)
                    && old_entry.as_ref().is_some_and(|o| o.hardlink == e.hardlink) =>
            {
                fs::hard_link(&original, &p)?;
                0
            }
            Kind::File => materialize_reusing_file(source, e.id, old, &original, &p)?,
        };
        if e.kind == Kind::File {
            links.remember(e.hardlink.as_deref(), e.id, &p);
        }
        bytes = bytes
            .checked_add(written)
            .ok_or_else(|| invalid("written bytes overflow"))?;
    }
    apply_metadata(stage, &new_dir.metadata, false)?;
    Ok(bytes)
}

fn transaction_paths(meta: &Path, journal: &Journal) -> Result<(PathBuf, PathBuf)> {
    if !journal.staging.starts_with(".staging-")
        || journal.staging.contains('/')
        || journal.staging.contains('\\')
    {
        return Err(invalid("invalid activation journal"));
    }
    Ok((
        meta.join(&journal.staging),
        meta.join(journal.staging.replacen(".staging-", ".backup-", 1)),
    ))
}

fn move_old(output: &Path, backup: &Path, name: &str) -> Result<()> {
    let old = output.join(name);
    let saved = backup.join(name);
    if fs::symlink_metadata(&saved).is_ok() {
        return Ok(());
    }
    if fs::symlink_metadata(&old).is_ok() {
        fs::rename(old, saved)?;
    }
    Ok(())
}

fn finish_install(
    source: &mut dyn Source,
    journal: &Journal,
    output: &Path,
    meta: &Path,
) -> Result<()> {
    let (stage, backup) = transaction_paths(meta, journal)?;
    let pointer = meta.join("root");
    let committed = pointer.exists() && parse_ref(&bounded_read(&pointer, 65)?)? == journal.target;
    if !committed {
        ensure_dir(&backup)?;
        if journal.legacy {
            for name in ["active", "generations", "lock"] {
                move_old(output, &backup, name)?;
            }
        } else if let Some(previous) = journal.previous {
            let (root, _) = tree::snapshot(source, previous)?;
            let mut d = Directory::new(source, root)?;
            while let Some(e) = d.next(source)? {
                move_old(output, &backup, &e.name)?;
            }
        }
        let (root, _) = tree::snapshot(source, journal.target)?;
        let mut d = Directory::new(source, root)?;
        while let Some(e) = d.next(source)? {
            let path = stage.join(&e.name);
            if fs::symlink_metadata(&path).is_ok() {
                if fs::symlink_metadata(output.join(&e.name)).is_ok() {
                    return Err(invalid("unexpected entry during installation"));
                }
                fs::rename(path, output.join(&e.name))?;
            }
        }
        apply_metadata(output, &d.metadata, false)?;
        // Staged files were verified while being written; check the installed layout.
        verify_tree_shallow(source, journal.target, output)?;
        // One flush makes the installed tree durable before the root marker names it.
        sync_filesystem(output)?;
        source.retain(journal.target, false)?;
        atomic_write(&pointer, format!("{}\n", journal.target).as_bytes())?;
    }
    // After the root marker is durable, interrupted cleanup may safely be repeated.
    for path in [backup, stage] {
        if path.exists() {
            if !fs::symlink_metadata(&path)?.is_dir() {
                return Err(invalid("unsafe transaction directory"));
            }
            fs::remove_dir_all(path)?;
        }
    }
    sync_dir(meta)?;
    source.clear_pending(journal.target)?;
    Ok(())
}

pub fn sync_snapshot(
    source: &mut dyn Source,
    target: Id,
    state: &Path,
    output: &Path,
) -> Result<SyncResult> {
    ensure_dir(state)?;
    ensure_dir(output)?;
    let state = state.canonicalize()?;
    let output = output.canonicalize()?;
    if (state.starts_with(&output) && state != output.join(".mersync"))
        || output.starts_with(&state)
    {
        return Err(invalid(
            "state/output must not overlap except for output/.mersync",
        ));
    }
    let meta = output.join(".mersync");
    ensure_dir(&meta)?;
    let _state_lock = lock(&state)?;
    let _output_lock = if state != meta {
        Some(lock(&meta)?)
    } else {
        None
    };
    let (root, _) = tree::snapshot(source, target)?;
    validate_root(source, root)?;
    let config = state.join("output.json");
    if config.exists() {
        let stored: PathBuf =
            serde_json::from_slice(&bounded_read(&config, 65536)?).map_err(json_error)?;
        if stored != output {
            return Err(invalid("state belongs to another output"));
        }
    } else {
        atomic_write(&config, &serde_json::to_vec(&output).map_err(json_error)?)?;
    }
    let journal_path = state.join("journal.json");
    // After an interrupted sync the installed files are checked by content.
    let recovered = journal_path.exists();
    if recovered {
        let journal: Journal =
            serde_json::from_slice(&bounded_read(&journal_path, 65536)?).map_err(json_error)?;
        let (stage, _) = transaction_paths(&meta, &journal)?;
        if journal.phase == Phase::Installing {
            finish_install(source, &journal, &output, &meta)?;
        } else {
            if stage.exists() {
                if !fs::symlink_metadata(&stage)?.is_dir() {
                    return Err(invalid("unsafe stale staging"));
                }
                fs::remove_dir_all(stage)?;
                sync_dir(&meta)?;
            }
            source.clear_pending(journal.target)?;
        }
        fs::remove_file(&journal_path)?;
        sync_dir(&state)?;
    }
    let previous = active_root(&output)?;
    let legacy = !meta.join("root").exists() && previous.is_some();
    let original = if legacy {
        let generations = output.join("generations");
        if !fs::symlink_metadata(&generations)?.is_dir() {
            return Err(invalid("unsafe legacy generations"));
        }
        for e in fs::read_dir(&output)? {
            let name = e?.file_name();
            if ![".mersync", "active", "generations", "lock"]
                .iter()
                .any(|n| name == *n)
            {
                return Err(invalid("unexpected files in legacy output"));
            }
        }
        generations.join(previous.unwrap().to_string())
    } else {
        output.clone()
    };
    // A completed previous sync is trusted after a cheap layout/metadata check. If that
    // fails, or the last sync was interrupted and its content check fails, the tree is
    // healed: every file is rebuilt from verified local chunks plus downloads.
    let trusted = match previous {
        Some(previous) => {
            let check = if recovered {
                verify_tree(source, previous, &original)
            } else {
                verify_tree_shallow(source, previous, &original)
            };
            check
                .inspect_err(|e| tracing::warn!(%e, "installed tree does not verify; healing"))
                .is_ok()
        }
        None => {
            for e in fs::read_dir(&output)? {
                if e?.file_name() != ".mersync" {
                    return Err(invalid("output contains unmanaged files"));
                }
            }
            true
        }
    };
    if previous == Some(target) && !legacy && trusted {
        source.retain(target, false)?;
        source.clear_pending(target)?;
        return Ok(SyncResult {
            target,
            previous,
            bytes_written: 0,
            changed_files: 0,
            unchanged: true,
        });
    }
    let old_root = previous
        .map(|id| tree::snapshot(source, id).map(|s| s.0))
        .transpose()?;
    let mut changed_files = 0;
    if let Some(previous) = previous {
        tree::diff(source, previous, target, |c| {
            if c.kind == Kind::File {
                changed_files += 1;
            }
            Ok(())
        })?;
    } else {
        changed_files = count_files(source, root, 0)?;
    }
    let mut journal = Journal {
        target,
        previous,
        legacy,
        phase: Phase::Preparing,
        staging: format!(".staging-{}", unique()),
    };
    let (stage, _) = transaction_paths(&meta, &journal)?;
    atomic_write(
        &journal_path,
        &serde_json::to_vec(&journal).map_err(json_error)?,
    )?;
    source.pending(target)?;
    let bytes_written = stage_dir(
        source,
        root,
        old_root,
        &original,
        &stage,
        0,
        &mut MaterializedLinks {
            heal: !trusted,
            ..Default::default()
        },
    )?;
    // Reconstructed files were digest-checked while written; unchanged files were
    // hardlinked from the checked installed tree.
    verify_tree_shallow(source, target, &stage)?;
    // Staged data must be durable before installation starts moving entries.
    sync_filesystem(&stage)?;
    journal.phase = Phase::Installing;
    atomic_write(
        &journal_path,
        &serde_json::to_vec(&journal).map_err(json_error)?,
    )?;
    if !trusted {
        // Healing may target the installed root; without its marker the install runs
        // (and is replayed from the journal if interrupted).
        match fs::remove_file(meta.join("root")) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    finish_install(source, &journal, &output, &meta)?;
    fs::remove_file(journal_path)?;
    sync_dir(&state)?;
    Ok(SyncResult {
        target,
        previous,
        bytes_written,
        changed_files,
        unchanged: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resumes_every_installation_phase_without_retaining_payloads() {
        for checkpoint in 0..7 {
            let t = tempfile::tempdir().unwrap();
            let src = t.path().join("source");
            let output = t.path().join("output");
            let meta = output.join(".mersync");
            fs::create_dir_all(src.join("stable")).unwrap();
            fs::write(src.join("stable/file"), b"same").unwrap();
            fs::hard_link(src.join("stable/file"), src.join("stable-alias")).unwrap();
            fs::write(src.join("alpha"), b"old").unwrap();
            fs::write(src.join("removed"), b"remove").unwrap();
            let repo = mersync_store::Store::new(t.path().join("repo")).unwrap();
            let a = mersync_publisher::publish(&src, &repo, Default::default(), false).unwrap();
            let url = format!("file://{}", repo.root.display());
            let mut store = mersync_transport::UrlSource::new(
                &url,
                mersync_store::Store::metadata(&meta).unwrap(),
                false,
            )
            .unwrap();
            sync_snapshot(&mut store, a, &meta, &output).unwrap();
            fs::write(src.join("alpha"), b"new").unwrap();
            fs::remove_file(src.join("removed")).unwrap();
            fs::write(src.join("added"), b"added").unwrap();
            let b = mersync_publisher::publish(&src, &repo, Default::default(), false).unwrap();
            let old_root = tree::snapshot(&mut store, a).unwrap().0;
            let root = tree::snapshot(&mut store, b).unwrap().0;
            let journal = Journal {
                target: b,
                previous: Some(a),
                legacy: false,
                phase: Phase::Installing,
                staging: ".staging-interrupted".into(),
            };
            let (stage, backup) = transaction_paths(&meta, &journal).unwrap();
            stage_dir(
                &mut store,
                root,
                Some(old_root),
                &output,
                &stage,
                0,
                &mut MaterializedLinks::default(),
            )
            .unwrap();
            atomic_write(
                &meta.join("journal.json"),
                &serde_json::to_vec(&journal).unwrap(),
            )
            .unwrap();
            store.pending(b).unwrap();
            ensure_dir(&backup).unwrap();
            if checkpoint >= 1 {
                let mut d = Directory::new(&mut store, old_root).unwrap();
                while let Some(e) = d.next(&mut store).unwrap() {
                    move_old(&output, &backup, &e.name).unwrap();
                    if checkpoint == 1 {
                        break;
                    }
                }
            }
            if checkpoint >= 3 {
                let mut d = Directory::new(&mut store, root).unwrap();
                while let Some(e) = d.next(&mut store).unwrap() {
                    fs::rename(stage.join(&e.name), output.join(e.name)).unwrap();
                    if checkpoint == 3 {
                        break;
                    }
                }
            }
            if checkpoint >= 5 {
                atomic_write(&meta.join("root"), format!("{b}\n").as_bytes()).unwrap();
            }
            if checkpoint == 6 {
                fs::remove_file(backup.join("alpha")).unwrap();
            }
            drop(store);
            let mut store = mersync_transport::UrlSource::new(
                &url,
                mersync_store::Store::metadata(&meta).unwrap(),
                false,
            )
            .unwrap();
            assert_eq!(store.cache.metadata_refs("pending").unwrap(), vec![b]);
            sync_snapshot(&mut store, b, &meta, &output).unwrap();
            assert!(store.cache.metadata_refs("pending").unwrap().is_empty());
            assert_eq!(active_root(&output).unwrap(), Some(b));
            verify_tree(&mut store, b, &output).unwrap();
            assert_eq!(fs::read(output.join("alpha")).unwrap(), b"new");
            assert!(!output.join("removed").exists());
            assert!(!stage.exists());
            assert!(!backup.exists());
            assert!(!meta.join("journal.json").exists());
        }
    }

    #[test]
    fn refuses_unmanaged_files_and_reserved_metadata_paths() {
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("source");
        let output = t.path().join("output");
        let state = output.join(".mersync");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&output).unwrap();
        fs::write(output.join("mine"), b"keep").unwrap();
        let mut store = mersync_store::Store::new(t.path().join("repo")).unwrap();
        let root = mersync_publisher::publish(&src, &store, Default::default(), false).unwrap();
        assert!(sync_snapshot(&mut store, root, &state, &output).is_err());
        assert_eq!(fs::read(output.join("mine")).unwrap(), b"keep");
        fs::create_dir(src.join(".mersync")).unwrap();
        let root = mersync_publisher::publish(&src, &store, Default::default(), false).unwrap();
        assert!(
            sync_snapshot(&mut store, root, &state, &output)
                .unwrap_err()
                .to_string()
                .contains("reserved")
        );
    }
}
