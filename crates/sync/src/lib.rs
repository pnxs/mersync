mod config;
pub mod gc;
mod snapshot;
pub mod tree;
pub use config::{CONFIG, Config};
use mersync_core::{Id, Kind, MAX_DEPTH, Metadata, Object, OrInvalid, Result, invalid};
use mersync_store::{
    Root, atomic_write, bounded_read, ensure_dir, lock, open_nofollow, remove_if_present, sync_dir,
    sync_filesystem, unique, write_ref,
};
use mersync_transport::{ProgressEvent, Source, TransferMode};
pub use snapshot::{JOURNAL, PendingSync, SyncResult, active_root, pending_sync, sync_snapshot};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, BufWriter, Write},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Component, Path, PathBuf},
};
use tree::{Change, Directory, LinkGroups, Operation};

/// Reserved directory for client configuration, metadata and recovery state.
pub const STATE_DIR: &str = ".mersync";

/// Resolve a target given as `latest`, a snapshot hash or a named ref.
pub fn resolve_target(source: &mut dyn Source, target: &str) -> Result<Id> {
    if target == "latest" {
        return source.latest();
    }
    match target.parse() {
        Ok(id) => Ok(id),
        Err(_) => source.named_target(target),
    }
}

/// Set standard directory permissions or file permissions with the recorded executable bits.
/// Apply the recorded modification time when one is present.
fn apply_metadata(path: &Path, metadata: &Metadata, file: bool) -> Result<()> {
    fs::set_permissions(
        path,
        fs::Permissions::from_mode(if file {
            0o644 | metadata.executable
        } else {
            0o755
        }),
    )?;
    if let Some((s, n)) = metadata.mtime {
        filetime::set_file_mtime(path, filetime::FileTime::from_unix_time(s, n))?;
    }
    Ok(())
}
/// Whether `m` is a regular file of `size` bytes with the selected `metadata`.
fn file_matches(m: &fs::Metadata, size: u64, metadata: &Metadata) -> bool {
    m.is_file()
        && m.len() == size
        && Metadata::selected(m, metadata.mtime.is_some(), true) == *metadata
}
/// Whether `m` is a directory with the selected `metadata`.
fn dir_matches(m: &fs::Metadata, metadata: &Metadata) -> bool {
    m.is_dir() && Metadata::selected(m, metadata.mtime.is_some(), false) == *metadata
}
/// Root entries are installed one by one, so they must be plain names other than the
/// reserved state directory.
fn check_root_entry(name: &str) -> Result<()> {
    if name == STATE_DIR || name.contains('/') {
        return Err(invalid(
            "snapshot root contains the reserved .mersync entry or nested paths",
        ));
    }
    Ok(())
}
/// Chunk bytes requested together while reconstructing a file; bounds client RAM.
const FETCH_WINDOW: u64 = 8 * 1024 * 1024;
const FETCH_CHUNKS: usize = 1024;
/// Create a new file from bounded batches of source chunks and apply its metadata.
/// Verify the reconstructed length and digest, returning the number of bytes written.
/// Fail if the destination exists; an error may leave a partial file for the caller to clean up.
///
/// # Panics
/// Panics if `path` has no parent component.
pub(crate) fn materialize_file(source: &mut dyn Source, id: Id, path: &Path) -> Result<u64> {
    let tree::FileObject {
        size,
        digest,
        tree: root,
        metadata,
        ..
    } = tree::file(source, id)?;
    ensure_dir(path.parent().unwrap())?;
    let mut f = OpenOptions::new().create_new(true).write(true).open(path)?;
    let mut hash = mersync_core::file_hasher();
    let mut written = 0u64;
    if let Some(root) = root {
        // Chunks are fetched in bounded windows so sources can coalesce requests.
        let mut window: Vec<(Id, u64)> = vec![];
        let mut pending = 0u64;
        let mut flush = |source: &mut dyn Source, window: &mut Vec<(Id, u64)>| -> Result<()> {
            for b in source.data_many(window)? {
                f.write_all(&b)?;
                hash.update(&b);
                source.progress(ProgressEvent::Written(b.len() as u64));
            }
            window.clear();
            Ok(())
        };
        let (bytes, _) = tree::chunks(source, root, |source, id, n| {
            written = written
                .checked_add(n)
                .ok_or_else(|| invalid("file length overflow"))?;
            if written > size {
                return Err(invalid("chunk tree exceeds file size"));
            }
            window.push((id, n));
            pending += n;
            if pending >= FETCH_WINDOW || window.len() >= FETCH_CHUNKS {
                flush(source, &mut window)?;
                pending = 0;
            }
            Ok(())
        })?;
        flush(source, &mut window)?;
        if bytes != size {
            return Err(invalid("chunk tree total/file length mismatch"));
        }
    }
    if written != size || Id::from(hash.finalize()) != digest {
        return Err(invalid("reconstructed file digest/length mismatch"));
    }
    apply_metadata(path, &metadata, true)?;
    Ok(written)
}
/// Check type, length, selected metadata, and the file content digest.
fn check_file(source: &mut dyn Source, id: Id, path: &Path) -> Result<()> {
    let file = tree::file(source, id)?;
    if !file_matches(&fs::symlink_metadata(path)?, file.size, &file.metadata) {
        return Err(invalid(format!(
            "file type/length/metadata mismatch: {}",
            path.display()
        )));
    }
    // The file digest proves the reconstructed content.
    let mut h = mersync_core::file_hasher();
    h.update_reader(open_nofollow(path)?)?;
    if Id::from(h.finalize()) != file.digest {
        return Err(invalid(format!("file digest mismatch: {}", path.display())));
    }
    Ok(())
}
/// Hardlink groups of an installed tree or package, checked against its inodes.
#[derive(Default)]
struct HardlinkCheck {
    groups: LinkGroups,
    /// Inode of each group's first member seen.
    group_inodes: BTreeMap<String, (u64, u64)>,
    /// Identity (group or independent file) of each inode with several links.
    inodes: BTreeMap<(u64, u64), String>,
}
impl HardlinkCheck {
    /// Check a file's inode against its declared hardlink group and record its membership.
    /// Reject links between independent files; return whether this file needs its own content check.
    fn observe(
        &mut self,
        anchor: Option<&str>,
        id: Id,
        relative: &str,
        path: &Path,
    ) -> Result<bool> {
        let metadata = fs::symlink_metadata(path)?;
        if !metadata.is_file() {
            return Err(invalid("hardlink member is not a regular file"));
        }
        let inode = (metadata.dev(), metadata.ino());
        if metadata.nlink() > 1 {
            let identity = match anchor {
                Some(a) => format!("group:{a}"),
                None => format!("file:{relative}"),
            };
            if let Some(previous) = self.inodes.insert(inode, identity.clone())
                && previous != identity
            {
                return Err(invalid("unexpected hardlink between independent files"));
            }
        }
        let Some(anchor) = anchor else {
            return Ok(true);
        };
        let first = self.groups.add(anchor, id, relative)?;
        match self.group_inodes.get(anchor) {
            Some(expected) if *expected != inode => Err(invalid(
                "hardlink group does not share its expected file inode",
            )),
            Some(_) => Ok(first),
            None => {
                self.group_inodes.insert(anchor.to_owned(), inode);
                Ok(first)
            }
        }
    }
}
/// The structure of one directory listing. A listing at the publisher's depth limit
/// holds its whole subtree: subdirectories appear as entries whose Directory object
/// is empty and only carries metadata, followed by their contents as relative paths.
#[derive(Default)]
pub(crate) struct Listing {
    /// Entries directly in the listed directory.
    top: usize,
    /// Directory entries handled inline, with their number of listed children.
    dirs: BTreeMap<String, usize>,
}
impl Listing {
    /// Register `name`; a relative path must follow its parent directory's entry.
    pub(crate) fn add(&mut self, name: &str) -> Result<()> {
        match name.rsplit_once('/') {
            None => self.top += 1,
            Some((parent, _)) => {
                *self
                    .dirs
                    .get_mut(parent)
                    .ok_or_else(|| invalid(format!("{name} is listed without its directory")))? += 1
            }
        }
        Ok(())
    }
    /// Register an inline directory with no children counted yet.
    pub(crate) fn add_dir(&mut self, name: &str) {
        self.dirs.insert(name.to_owned(), 0);
    }
}
/// Metadata of a Directory object that lists nothing (an empty directory, or a
/// subdirectory of a flattened listing).
pub(crate) fn empty_dir(source: &mut dyn Source, id: Id) -> Result<Option<Metadata>> {
    match source.object(id)? {
        Object::Directory {
            metadata,
            entries,
            pages,
        } => Ok((entries.is_empty() && pages.is_empty()).then_some(metadata)),
        _ => Err(invalid("expected Directory")),
    }
}
/// Count immediate directory entries, optionally excluding the reserved state directory.
fn entry_count(path: &Path, skip_state: bool) -> Result<usize> {
    Ok(fs::read_dir(path)?.try_fold(0, |n, e| {
        let e = e?;
        Ok::<_, std::io::Error>(n + usize::from(!(skip_state && e.file_name() == STATE_DIR)))
    })?)
}
/// Verify a directory's layout, selected metadata, and hardlink relationships recursively.
/// Optionally verify file contents, and reject unexpected entries or excessive depth.
fn check_dir(
    source: &mut dyn Source,
    id: Id,
    path: &Path,
    depth: usize,
    prefix: &str,
    links: &mut HardlinkCheck,
) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(invalid("tree depth limit"));
    }
    let mut d = Directory::new(source, id)?;
    if !dir_matches(&fs::symlink_metadata(path)?, &d.metadata) {
        return Err(invalid(format!(
            "directory type/metadata mismatch: {}",
            path.display()
        )));
    }
    let mut listing = Listing::default();
    while let Some(e) = d.next(source)? {
        if depth == 0 {
            check_root_entry(&e.name)?;
        }
        listing.add(&e.name)?;
        let p = path.join(&e.name);
        let relative = if prefix.is_empty() {
            e.name.clone()
        } else {
            format!("{prefix}/{}", e.name)
        };
        match e.kind {
            Kind::Directory => match empty_dir(source, e.id)? {
                // Checked here: its children, if any, are in this listing.
                Some(metadata) => {
                    if !dir_matches(&fs::symlink_metadata(&p)?, &metadata) {
                        return Err(invalid(format!(
                            "directory type/metadata mismatch: {}",
                            p.display()
                        )));
                    }
                    listing.add_dir(&e.name);
                }
                None => check_dir(source, e.id, &p, depth + 1, &relative, links)?,
            },
            Kind::File => {
                if links.observe(e.hardlink.as_deref(), e.id, &relative, &p)? {
                    check_file(source, e.id, &p)?;
                }
            }
        }
    }
    let unexpected = |p: &Path| invalid(format!("unexpected directory entries: {}", p.display()));
    if entry_count(path, depth == 0)? != listing.top {
        return Err(unexpected(path));
    }
    for (dir, children) in &listing.dirs {
        let p = path.join(dir);
        if entry_count(&p, false)? != *children {
            return Err(unexpected(&p));
        }
    }
    Ok(())
}
/// Verify a tree completely, including every file's content digest.
pub fn verify_tree(source: &mut dyn Source, target: Id, path: &Path) -> Result<()> {
    let (root, _, hardlinks) = tree::snapshot_details(source, target)?;
    let mut links = HardlinkCheck::default();
    check_dir(source, root, path, 0, "", &mut links)?;
    links.groups.finish(hardlinks)
}

/// Resolve a path against the current directory and normalize dot components lexically.
/// This does not access the target or resolve symlinks.
fn absolute(path: &Path) -> Result<PathBuf> {
    let p = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut out = PathBuf::new();
    for c in p.components() {
        match c {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            _ => out.push(c.as_os_str()),
        }
    }
    Ok(out)
}
#[derive(serde::Serialize)]
pub struct ExportResult {
    pub from: Id,
    pub to: Id,
    pub changes: u64,
    pub bytes_written: u64,
}
/// The change report of a package.
pub const REPORT: &str = "changes.json";
/// Publish an incremental package with changed payloads under `files/` and the change
/// report `changes.json`. Lock the state and package destination, reuse verified
/// installed chunks where possible, and retain the target as the export baseline.
/// Verify an existing package instead of replacing it. State and package must not overlap.
pub fn export_incremental(
    source: &mut dyn Source,
    from: Id,
    to: Id,
    state: &Path,
    output: &Path,
) -> Result<ExportResult> {
    ensure_dir(state)?;
    let _state_lock = lock(state)?;
    let output = absolute(output)?;
    let parent = output
        .parent()
        .ok_or_else(|| invalid("package needs parent"))?;
    ensure_dir(parent)?;
    let _output_lock = lock(&parent.join(".mersync-packages"))?;
    let state = state.canonicalize()?;
    let parent = parent.canonicalize()?;
    let output = parent.join(output.file_name().unwrap());
    if state.starts_with(&output) || output.starts_with(&state) {
        return Err(invalid("state/package overlap"));
    }
    tree::snapshot(source, from)?;
    tree::validate_hardlink_groups(source, to)?;
    // The target becomes the baseline of the next export.
    source.keep_root(Root::Exported, to)?;
    if output.exists() {
        return verify_package(source, from, to, &output);
    }
    // An installed copy of the baseline lends its verified chunks.
    let installed = match Config::load(&state)?
        .map(|c| c.output_dir(&state))
        .transpose()?
    {
        Some(dir)
            if active_root(&dir)? == Some(from)
                && !state.join(JOURNAL).exists()
                && verify_tree(source, from, &dir).is_ok() =>
        {
            Some(dir)
        }
        _ => None,
    };
    let stage = parent.join(format!(".mersync-package-{}", unique()));
    ensure_dir(&stage.join("files"))?;
    let result = build_package(source, from, to, &stage, installed.as_deref()).and_then(
        |(changes, bytes_written)| {
            // One filesystem flush makes every payload durable before publication.
            sync_filesystem(&stage)?;
            fs::rename(&stage, &output)?;
            sync_dir(&parent)?;
            Ok(ExportResult {
                from,
                to,
                changes,
                bytes_written,
            })
        },
    );
    if result.is_err() && stage.exists() {
        fs::remove_dir_all(stage)?;
    }
    result
}
/// Write the payloads and report of a package into `stage`; returns the change count
/// and payload bytes written.
fn build_package(
    source: &mut dyn Source,
    from: Id,
    to: Id,
    stage: &Path,
    installed: Option<&Path>,
) -> Result<(u64, u64)> {
    let spool = stage.join(".changes.ndjson");
    let count = spool_diff(source, from, to, &spool)?;
    let mut bytes = 0u64;
    let mut links = snapshot::MaterializedLinks::default();
    let mut w = BufWriter::new(File::create(stage.join(REPORT))?);
    write_report(&mut w, from, to, &spool, |c| {
        if c.operation == Operation::Delete {
            return Ok(());
        }
        let path = stage.join("files").join(&c.path);
        if c.kind == Kind::Directory {
            return ensure_dir(&path);
        }
        let id = c.new.ok_or_else(|| invalid("missing target file"))?;
        if links.link(c.hardlink.as_deref(), id, &path)? {
            return Ok(());
        }
        let written = match installed {
            Some(installed) => {
                let original = installed.join(&c.path);
                snapshot::materialize_reusing_file(source, id, c.old, &original, &path)?.0
            }
            None => materialize_file(source, id, &path)?,
        };
        bytes = bytes
            .checked_add(written)
            .ok_or_else(|| invalid("written bytes overflow"))?;
        links.remember(c.hardlink.as_deref(), id, &path);
        Ok(())
    })?;
    w.flush()?;
    w.get_ref().sync_all()?;
    drop(w);
    fs::remove_file(spool)?;
    Ok((count, bytes))
}
/// Write the changes between two snapshots to `spool`, one JSON record per line.
/// Returns the number of changes.
fn spool_diff(source: &mut dyn Source, from: Id, to: Id, spool: &Path) -> Result<u64> {
    let mut w = BufWriter::new(File::create(spool)?);
    let mut count = 0;
    tree::diff(source, from, to, |c| {
        serde_json::to_writer(&mut w, &c).or_invalid()?;
        w.write_all(b"\n")?;
        count += 1;
        Ok(())
    })?;
    w.flush()?;
    Ok(count)
}
/// Write the JSON change report for the spooled changes, passing each to `each`.
fn write_report(
    w: &mut impl Write,
    from: Id,
    to: Id,
    spool: &Path,
    mut each: impl FnMut(Change) -> Result<()>,
) -> Result<()> {
    let version = tree::REPORT_VERSION;
    write!(
        w,
        "{{\"version\":{version},\"from\":\"{from}\",\"to\":\"{to}\",\"changes\":["
    )?;
    for (i, line) in BufReader::new(File::open(spool)?).lines().enumerate() {
        let line = line?;
        if i > 0 {
            w.write_all(b",")?;
        }
        w.write_all(line.as_bytes())?;
        each(serde_json::from_str(&line).or_invalid()?)?;
    }
    w.write_all(b"]}\n")?;
    Ok(())
}
/// Validate an existing package's report, payload layout, file contents, and hardlink relationships.
/// Return its change count with zero bytes written, or fail if it conflicts with the requested diff.
fn verify_package(source: &mut dyn Source, from: Id, to: Id, path: &Path) -> Result<ExportResult> {
    if !fs::symlink_metadata(path)?.is_dir() || !fs::symlink_metadata(path.join("files"))?.is_dir()
    {
        return Err(invalid("package must contain real directories"));
    }
    let work = path
        .parent()
        .unwrap()
        .join(format!(".verify-package-{}", unique()));
    ensure_dir(&work.join("layout"))?;
    let result = check_package(source, from, to, path, &work);
    fs::remove_dir_all(work)?;
    result
}
/// `verify_package` using the scratch directory `work`.
fn check_package(
    source: &mut dyn Source,
    from: Id,
    to: Id,
    path: &Path,
    work: &Path,
) -> Result<ExportResult> {
    let spool = work.join("changes.ndjson");
    let layout = work.join("layout");
    let count = spool_diff(source, from, to, &spool)?;
    let mut links = HardlinkCheck::default();
    // Reports are compared by digest.
    let mut expected = mersync_core::file_hasher();
    write_report(&mut expected, from, to, &spool, |c| {
        if c.operation == Operation::Delete {
            return Ok(());
        }
        let p = path.join("files").join(&c.path);
        match c.kind {
            Kind::File => {
                let id = c.new.ok_or_else(|| invalid("missing target file"))?;
                let marker = layout.join(&c.path);
                ensure_dir(marker.parent().unwrap())?;
                File::create(marker)?;
                if links.observe(c.hardlink.as_deref(), id, &c.path, &p)? {
                    check_file(source, id, &p)?;
                }
            }
            Kind::Directory => {
                ensure_dir(&layout.join(&c.path))?;
                if !fs::symlink_metadata(p)?.is_dir() {
                    return Err(invalid("missing package directory"));
                }
            }
        }
        Ok(())
    })?;
    let mut actual = mersync_core::file_hasher();
    actual.update_reader(File::open(path.join(REPORT))?)?;
    check_layout(&layout, &path.join("files"), 0)?;
    if expected.finalize() != actual.finalize() {
        return Err(invalid(
            "existing package report conflicts with requested baseline/target",
        ));
    }
    Ok(ExportResult {
        from,
        to,
        changes: count,
        bytes_written: 0,
    })
}

/// Compare directory and file types against an expected payload layout.
/// Reject missing or extra entries, symlinks, and excessive recursion depth.
fn check_layout(expected: &Path, actual: &Path, depth: usize) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(invalid("package depth limit"));
    }
    let mut count = 0;
    for e in fs::read_dir(expected)? {
        let e = e?;
        count += 1;
        let p = actual.join(e.file_name());
        let m = fs::symlink_metadata(&p)?;
        if e.file_type()?.is_dir() {
            if !m.is_dir() {
                return Err(invalid("package directory type mismatch"));
            }
            check_layout(&e.path(), &p, depth + 1)?;
        } else if !m.is_file() {
            return Err(invalid("package file type mismatch"));
        }
    }
    if count != entry_count(actual, false)? {
        return Err(invalid("unexpected package payload"));
    }
    Ok(())
}
