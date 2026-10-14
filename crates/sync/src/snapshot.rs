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
    files: u64,
    /// Staging root, so traces can show tree-relative paths.
    root: PathBuf,
}
impl MaterializedLinks {
    /// Format a path relative to the staging root for diagnostics, falling back to the full path.
    fn show(&self, path: &Path) -> String {
        path.strip_prefix(&self.root)
            .unwrap_or(path)
            .display()
            .to_string()
    }
    /// Link to an already materialized member of `anchor`, returning whether a link was created.
    /// Reject a member whose file ID differs from the group's recorded ID.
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
    /// Record the first materialized member of a hardlink group; ignore independent files.
    pub(super) fn remember(&mut self, anchor: Option<&str>, id: Id, path: &Path) {
        if let Some(anchor) = anchor {
            self.groups
                .entry(anchor.to_owned())
                .or_insert((id, path.to_owned()));
        }
    }
}

/// The installed snapshot recorded in `.mersync/root`, if any.
pub fn active_root(output: &Path) -> Result<Option<Id>> {
    let pointer = output.join(STATE_DIR).join("root");
    if !pointer.exists() {
        return Ok(None);
    }
    Ok(Some(parse_ref(&bounded_read(&pointer, 65)?)?))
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

/// Reject root entries using the reserved state name or containing nested relative paths.
fn validate_root(source: &mut dyn Source, root: Id) -> Result<()> {
    let mut d = Directory::new(source, root)?;
    while let Some(e) = d.next(source)? {
        // Root entries are installed one by one, so they must be plain names.
        if e.name == STATE_DIR || e.name.contains('/') {
            return Err(invalid(
                "snapshot root contains the reserved .mersync entry or nested paths",
            ));
        }
    }
    Ok(())
}

struct ReuseSource<'a> {
    source: &'a mut dyn Source,
    file: File,
    chunks: BTreeMap<Id, (u64, u64)>,
    /// Chunks taken from the installed predecessor (for traces).
    reused: u64,
}
impl Source for ReuseSource<'_> {
    /// Delegate metadata reads to the underlying source.
    fn object(&mut self, id: Id) -> Result<Object> {
        self.source.object(id)
    }
    /// Delegate latest-snapshot lookup to the underlying source.
    fn latest(&mut self) -> Result<Id> {
        self.source.latest()
    }
    /// Reuse a verified local chunk when available, otherwise fetch it from the source.
    fn data(&mut self, id: Id, length: u64) -> Result<Vec<u8>> {
        if let Some(b) = self.local(id, length)? {
            return Ok(b);
        }
        self.source.data(id, length)
    }
    /// Reuse verified local chunks and batch-fetch the missing ones, preserving request order.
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
                self.reused += 1;
                return Ok(Some(b));
            }
        }
        Ok(None)
    }
}

/// Reconstruct a file using verified chunks from its installed predecessor where possible.
/// Re-chunk the predecessor with its original parameters and fetch missing chunks from the source.
/// Return bytes written and the number of locally reused chunks.
pub(super) fn materialize_reusing_file(
    source: &mut dyn Source,
    id: Id,
    old: Option<Id>,
    original: &Path,
    path: &Path,
) -> Result<(u64, u64)> {
    let Some(old) = old else {
        return Ok((materialize_file(source, id, path)?, 0));
    };
    // A missing or replaced predecessor (e.g. after an interrupted sync) is rebuilt
    // from the source alone.
    let mut file = match open_nofollow(original) {
        Ok(file) if file.metadata()?.is_file() => file,
        _ => return Ok((materialize_file(source, id, path)?, 0)),
    };
    // Chunk lists are not cached between syncs: re-chunk the installed copy with its
    // snapshot's parameters, which reproduces its chunk boundaries and IDs.
    let Object::File { params, .. } = source.object(old)? else {
        return Err(invalid("expected File"));
    };
    let mut chunks = BTreeMap::new();
    let mut offset = 0u64;
    mersync_chunker::split(&mut file, params, |b| {
        chunks
            .entry(mersync_core::data_id(b))
            .or_insert((offset, b.len() as u64));
        offset += b.len() as u64;
        Ok(())
    })?;
    let mut reuse = ReuseSource {
        source,
        file,
        chunks,
        reused: 0,
    };
    let written = materialize_file(&mut reuse, id, path)?;
    Ok((written, reuse.reused))
}

/// Stage a directory tree, preserving hardlink groups and reusing eligible installed files.
/// Reconstruct changed or untrusted files, apply directory metadata after their children,
/// and return the number of file bytes written.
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
    // Inside an unchanged directory the installed files are trusted as they are; in a
    // changed one, files kept from the installed tree get a cheap stat check.
    let changed = old != Some(id);
    let mut new_dir = Directory::new(source, id)?;
    let mut old_dir = old.map(|id| Directory::new(source, id)).transpose()?;
    let mut old_entry = match &mut old_dir {
        Some(d) => d.next(source)?,
        None => None,
    };
    let mut bytes = 0u64;
    let mut listing = Listing::default();
    // Directories listed inline get their metadata after all entries, deepest first.
    let mut inline_dirs = vec![];
    while let Some(e) = new_dir.next(source)? {
        listing.add(&e.name)?;
        while old_entry.as_ref().is_some_and(|o| o.name < e.name) {
            old_entry = old_dir.as_mut().unwrap().next(source)?;
        }
        let old_entry = old_entry
            .as_ref()
            .filter(|o| o.name == e.name && o.kind == e.kind)
            .cloned();
        let old = old_entry.as_ref().map(|o| o.id);
        // An entry from a page shared with the installed snapshot is unchanged around
        // it, so its kept file is trusted like one in an unchanged directory.
        let same_page =
            old_entry.is_some() && old_dir.as_ref().and_then(|d| d.page()) == new_dir.page();
        let p = stage.join(&e.name);
        let original = original.join(&e.name);
        let written = match e.kind {
            Kind::Directory => match empty_dir(source, e.id)? {
                Some(metadata) => {
                    ensure_dir(&p)?;
                    listing.add_dir(&e.name);
                    inline_dirs.push((p.clone(), metadata));
                    0
                }
                None => stage_dir(source, e.id, old, &original, &p, depth + 1, links)?,
            },
            Kind::File if links.link(e.hardlink.as_deref(), e.id, &p)? => {
                tracing::trace!("{}: linked into its hardlink group", links.show(&p));
                0
            }
            // An untrusted installed tree is rebuilt, reusing its chunks that still verify.
            Kind::File
                if !links.heal
                    && old == Some(e.id)
                    && old_entry.as_ref().is_some_and(|o| o.hardlink == e.hardlink)
                    && (!changed
                        || same_page
                        || kept_file_matches(source, e.id, &original, links, &p)?) =>
            {
                tracing::trace!("{}: unchanged, kept", links.show(&p));
                fs::hard_link(&original, &p)?;
                0
            }
            Kind::File => {
                let (written, reused) = materialize_reusing_file(source, e.id, old, &original, &p)?;
                tracing::debug!(
                    "{}: written, {written} bytes ({reused} chunks reused locally)",
                    links.show(&p)
                );
                written
            }
        };
        if e.kind == Kind::File {
            links.files = links
                .files
                .checked_add(1)
                .ok_or_else(|| invalid("file count overflow"))?;
            links.remember(e.hardlink.as_deref(), e.id, &p);
        }
        bytes = bytes
            .checked_add(written)
            .ok_or_else(|| invalid("written bytes overflow"))?;
    }
    for (path, metadata) in inline_dirs.iter().rev() {
        apply_metadata(path, metadata, false)?;
    }
    apply_metadata(stage, &new_dir.metadata, false)?;
    Ok(bytes)
}

/// Whether an installed file still has the type, length and selected metadata of its
/// File object; otherwise it is rebuilt.
fn kept_file_matches(
    source: &mut dyn Source,
    id: Id,
    installed: &Path,
    links: &MaterializedLinks,
    staged: &Path,
) -> Result<bool> {
    let Object::File { size, metadata, .. } = source.object(id)? else {
        return Err(invalid("expected File"));
    };
    let matches = fs::symlink_metadata(installed).is_ok_and(|m| {
        m.is_file()
            && m.len() == size
            && mersync_publisher::selected(&m, metadata.mtime.is_some(), true) == metadata
    });
    if !matches {
        tracing::warn!(
            "{}: installed copy differs from its snapshot; rebuilding",
            links.show(staged)
        );
    }
    Ok(matches)
}
/// Validate the journal's staging name and derive its staging and backup paths under `meta`.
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

/// Move an installed entry into the backup unless it is already backed up or absent.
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

/// Resume journaled entry moves, flush the installed tree, and commit its root marker.
/// After commit, remove staging and backup directories and clear the pending-download marker.
/// Cleanup is repeatable after interruption; the caller holds the state and output locks.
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
        if let Some(previous) = journal.previous {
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
        // Staged files were verified while being written and the moves are checked
        // above, so the installed tree is not walked again. One flush makes the installed tree durable before the root marker names it.
        sync_filesystem(output)?;
        source.keep_root(Root::Installed, journal.target)?;
        write_ref(&pointer, journal.target)?;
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

/// Install a snapshot through staged files and a recoverable activation journal.
/// Lock and bind the state and output, resume interrupted work, and reuse installed data.
/// Reject unmanaged output entries on first installation and overlapping state/output paths
/// except for the output's reserved state directory. Return installation and byte counts.
pub fn sync_snapshot(
    source: &mut dyn Source,
    target: Id,
    state: &Path,
    output: &Path,
) -> Result<SyncResult> {
    let result = sync_snapshot_inner(source, target, state, output);
    let reset = source.transfer_mode(TransferMode::Selective);
    result.and_then(|report| reset.map(|()| report))
}

fn sync_snapshot_inner(
    source: &mut dyn Source,
    target: Id,
    state: &Path,
    output: &Path,
) -> Result<SyncResult> {
    ensure_dir(state)?;
    ensure_dir(output)?;
    let state = state.canonicalize()?;
    let output = output.canonicalize()?;

    if (state.starts_with(&output) && state != output.join(STATE_DIR)) || output.starts_with(&state)
    {
        return Err(invalid(
            "state/output must not overlap except for output/.mersync",
        ));
    }

    let meta = output.join(STATE_DIR);
    ensure_dir(&meta)?;

    let _state_lock = lock(&state)?;
    let _output_lock = if state != meta {
        Some(lock(&meta)?)
    } else {
        None
    };

    if active_root(&output)?.is_none() {
        source.transfer_mode(TransferMode::FullMetadata)?;
    }
    let (root, _) = tree::snapshot(source, target)?;
    validate_root(source, root)?;
    Config::bind(&state, &output)?;
    let journal_path = state.join("journal.json");

    // After an interrupted sync the installed files are checked by content.
    let recovered = journal_path.exists();
    if recovered {
        let journal: Journal =
            serde_json::from_slice(&bounded_read(&journal_path, 65536)?).or_invalid()?;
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
    // A completed previous sync is trusted without walking the tree; kept files in
    // changed directories are checked while staging. After an interrupted sync the
    // installed content is verified, and a mismatch heals the tree: every file is
    // rebuilt from verified local chunks plus downloads.
    let trusted = match previous {
        Some(previous) if recovered => verify_tree(source, previous, &output)
            .inspect_err(|e| tracing::warn!(%e, "installed tree does not verify; healing"))
            .is_ok(),
        Some(_) => true,
        None => {
            for e in fs::read_dir(&output)? {
                if e?.file_name() != STATE_DIR {
                    return Err(invalid("output contains unmanaged files"));
                }
            }
            true
        }
    };

    tracing::debug!(
        "target {target}, installed {}, installed tree {}",
        previous.map_or("nothing".into(), |p| p.to_string()),
        if trusted {
            "trusted"
        } else {
            "untrusted, healing"
        }
    );

    if previous == Some(target) && trusted {
        source.keep_root(Root::Installed, target)?;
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
    }

    let mut journal = Journal {
        target,
        previous,
        phase: Phase::Preparing,
        staging: format!(".staging-{}", unique()),
    };
    let (stage, _) = transaction_paths(&meta, &journal)?;
    atomic_write(&journal_path, &serde_json::to_vec(&journal).or_invalid()?)?;
    source.pending(target)?;
    if previous.is_none() {
        source.transfer_mode(TransferMode::FullContent)?;
    }
    let mut links = MaterializedLinks {
        heal: !trusted,
        root: stage.clone(),
        ..Default::default()
    };
    let bytes_written = stage_dir(source, root, old_root, &output, &stage, 0, &mut links)?;
    if previous.is_none() {
        changed_files = links.files;
    }

    // Reconstructed files were digest-checked while written and kept files were
    // checked when linked, so the staged tree is not walked again. Staged data must be durable before installation starts moving entries.
    sync_filesystem(&stage)?;
    journal.phase = Phase::Installing;
    atomic_write(&journal_path, &serde_json::to_vec(&journal).or_invalid()?)?;
    if !trusted {
        // Healing may target the installed root; without its marker the install runs
        // (and is replayed from the journal if interrupted).
        remove_if_present(&meta.join("root"))?;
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

    /// Check recovery at installation checkpoints and cleanup of journals, pending markers, and staging.
    #[test]
    fn resumes_every_installation_phase_without_retaining_payloads() {
        for checkpoint in 0..7 {
            let t = tempfile::tempdir().unwrap();
            let src = t.path().join("source");
            let output = t.path().join("output");
            let meta = output.join(STATE_DIR);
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
                write_ref(&meta.join("root"), b).unwrap();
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

    /// Check that initial sync preserves unmanaged files and rejects snapshots using the state path.
    #[test]
    fn refuses_unmanaged_files_and_reserved_metadata_paths() {
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("source");
        let output = t.path().join("output");
        let state = output.join(STATE_DIR);
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&output).unwrap();
        fs::write(output.join("mine"), b"keep").unwrap();
        let mut store = mersync_store::Store::new(t.path().join("repo")).unwrap();
        let root = mersync_publisher::publish(&src, &store, Default::default(), false).unwrap();
        assert!(sync_snapshot(&mut store, root, &state, &output).is_err());
        assert_eq!(fs::read(output.join("mine")).unwrap(), b"keep");
        fs::create_dir(src.join(STATE_DIR)).unwrap();
        let root = mersync_publisher::publish(&src, &store, Default::default(), false).unwrap();
        assert!(
            sync_snapshot(&mut store, root, &state, &output)
                .unwrap_err()
                .to_string()
                .contains("reserved")
        );
    }
}
