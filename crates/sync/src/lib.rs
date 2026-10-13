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
use mersync_transport::Source;
pub use snapshot::{SyncResult, active_root, sync_snapshot};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, BufWriter, Read, Write},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Component, Path, PathBuf},
};
use tree::{Change, Directory, Operation};

/// Reserved directory for client configuration, metadata and recovery state.
pub const STATE_DIR: &str = ".mersync";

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
/// Read a file object and return its length, content digest, chunk-tree root, and metadata.
fn file_object(source: &mut dyn Source, id: Id) -> Result<(u64, Id, Option<Id>, Metadata)> {
    match source.object(id)? {
        Object::File {
            size,
            digest,
            tree,
            metadata,
            ..
        } => Ok((size, digest, tree, metadata)),
        _ => Err(invalid("expected File")),
    }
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
pub fn materialize_file(source: &mut dyn Source, id: Id, path: &Path) -> Result<u64> {
    let (size, digest, root, metadata) = file_object(source, id)?;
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
    if written != size || Id(*hash.finalize().as_bytes()) != digest {
        return Err(invalid("reconstructed file digest/length mismatch"));
    }
    apply_metadata(path, &metadata, true)?;
    Ok(written)
}
/// Check type, length and selected metadata; with `content`, also verify the file digest.
fn check_file(source: &mut dyn Source, id: Id, path: &Path, content: bool) -> Result<()> {
    let (size, digest, _, metadata) = file_object(source, id)?;
    let m = fs::symlink_metadata(path)?;
    if !m.is_file() || m.len() != size {
        return Err(invalid(format!(
            "file type/length mismatch: {}",
            path.display()
        )));
    }
    let actual = mersync_publisher::selected(&m, metadata.mtime.is_some(), true);
    if actual != metadata {
        return Err(invalid(format!(
            "file metadata mismatch: {}",
            path.display()
        )));
    }
    if !content {
        return Ok(());
    }
    let mut f = open_nofollow(path)?;
    let mut h = mersync_core::file_hasher();
    let mut buf = [0u8; 65536];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    // The digest proves the content; chunk lists are not kept between syncs.
    if Id(*h.finalize().as_bytes()) != digest {
        return Err(invalid(format!("file digest mismatch: {}", path.display())));
    }
    Ok(())
}
#[derive(Default)]
struct HardlinkCheck {
    groups: BTreeMap<String, (Id, (u64, u64), String, usize)>,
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
        if let Some(anchor) = anchor {
            if let Some((expected_id, expected_inode, first, count)) = self.groups.get_mut(anchor) {
                if *expected_id != id || *expected_inode != inode {
                    return Err(invalid(
                        "hardlink group does not share its expected file inode",
                    ));
                }
                if relative < first.as_str() {
                    *first = relative.to_owned();
                }
                *count += 1;
                return Ok(false);
            }
            self.groups
                .insert(anchor.to_owned(), (id, inode, relative.to_owned(), 1));
        }
        Ok(true)
    }
    /// Check that observed groups match the snapshot's hardlink capability.
    /// Require at least two members per group and its smallest path as the anchor.
    fn finish(&self, advertised: bool) -> Result<()> {
        if advertised == self.groups.is_empty() {
            return Err(invalid(
                "snapshot hardlink capability does not match its tree",
            ));
        }
        for (anchor, (_, _, first, count)) in &self.groups {
            if anchor != first || *count < 2 {
                return Err(invalid("invalid hardlink group anchor/membership"));
            }
        }
        Ok(())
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
    content: bool,
) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(invalid("tree depth limit"));
    }
    let m = fs::symlink_metadata(path)?;
    if !m.is_dir() {
        return Err(invalid("expected real directory"));
    }
    let mut d = Directory::new(source, id)?;
    if mersync_publisher::selected(&m, d.metadata.mtime.is_some(), false) != d.metadata {
        return Err(invalid(format!(
            "directory metadata mismatch: {}",
            path.display()
        )));
    }
    let mut listing = Listing::default();
    while let Some(e) = d.next(source)? {
        if depth == 0 && (e.name == STATE_DIR || e.name.contains('/')) {
            return Err(invalid(
                "snapshot root contains the reserved .mersync entry or nested paths",
            ));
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
                    let m = fs::symlink_metadata(&p)?;
                    if !m.is_dir()
                        || mersync_publisher::selected(&m, metadata.mtime.is_some(), false)
                            != metadata
                    {
                        return Err(invalid(format!(
                            "directory type/metadata mismatch: {}",
                            p.display()
                        )));
                    }
                    listing.add_dir(&e.name);
                }
                None => check_dir(source, e.id, &p, depth + 1, &relative, links, content)?,
            },
            Kind::File => {
                if links.observe(e.hardlink.as_deref(), e.id, &relative, &p)? {
                    check_file(source, e.id, &p, content)?;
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
    check_tree(source, target, path, true)
}
/// Verify layout, types, lengths, selected metadata and hardlinks without reading
/// file contents.
pub fn verify_tree_shallow(source: &mut dyn Source, target: Id, path: &Path) -> Result<()> {
    check_tree(source, target, path, false)
}
/// Verify a snapshot's installed tree and hardlink capability, optionally checking file digests.
fn check_tree(source: &mut dyn Source, target: Id, path: &Path, content: bool) -> Result<()> {
    let Object::Snapshot {
        root, hardlinks, ..
    } = source.object(target)?
    else {
        return Err(invalid("expected Snapshot"));
    };
    let mut links = HardlinkCheck::default();
    check_dir(source, root, path, 0, "", &mut links, content)?;
    links.finish(hardlinks)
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
/// Publish an incremental package with changed payloads under `files/` and a JSON report.
/// Lock the state and package destination, reuse verified installed chunks where possible,
/// and retain the target as the export baseline. Verify an existing package instead of replacing it.
/// The report must be inside the package but outside `files/`; state and package must not overlap.
pub fn export_incremental(
    source: &mut dyn Source,
    from: Id,
    to: Id,
    state: &Path,
    output: &Path,
    changes: &Path,
) -> Result<ExportResult> {
    ensure_dir(state)?;
    let _state_lock = lock(state)?;
    let output = absolute(output)?;
    let changes = absolute(changes)?;
    let rel = changes
        .strip_prefix(&output)
        .map_err(|_| invalid("change report must be inside package"))?;
    if rel.as_os_str().is_empty() || rel.starts_with("files") {
        return Err(invalid("change report must be outside files/"));
    }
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
    tree::snapshot(source, to)?;
    let version = tree::REPORT_VERSION;
    tree::validate_hardlink_groups(source, to)?;
    // The target becomes the baseline of the next export.
    source.keep_root(Root::Exported, to)?;
    if output.exists() {
        return verify_package(source, from, to, &output, rel);
    }
    let installed = if let Some(installed) = Config::load(&state)?
        .map(|c| c.output_dir(&state))
        .transpose()?
    {
        if active_root(&installed)? == Some(from) && !state.join("journal.json").exists() {
            if verify_tree(source, from, &installed).is_ok() {
                Some(installed)
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };
    let stage = parent.join(format!(".mersync-package-{}", unique()));
    ensure_dir(&stage.join("files"))?;
    let result = (|| {
        let spool = stage.join(".changes.ndjson");
        let mut w = BufWriter::new(File::create(&spool)?);
        let mut count = 0u64;
        tree::diff(source, from, to, |c| {
            serde_json::to_writer(&mut w, &c).or_invalid()?;
            w.write_all(b"\n")?;
            count += 1;
            Ok(())
        })?;
        w.flush()?;
        drop(w);
        let mut bytes = 0u64;
        let mut links = snapshot::MaterializedLinks::default();
        for line in BufReader::new(File::open(&spool)?).lines() {
            let c: Change = serde_json::from_str(&line?).or_invalid()?;
            if c.operation != Operation::Delete {
                let path = stage.join("files").join(&c.path);
                match c.kind {
                    Kind::Directory => ensure_dir(&path)?,
                    Kind::File => {
                        let id = c.new.ok_or_else(|| invalid("missing target file"))?;
                        if links.link(c.hardlink.as_deref(), id, &path)? {
                            continue;
                        }
                        bytes = bytes
                            .checked_add(if let Some(installed) = &installed {
                                snapshot::materialize_reusing_file(
                                    source,
                                    c.new.ok_or_else(|| invalid("missing target file"))?,
                                    c.old,
                                    &installed.join(&c.path),
                                    &path,
                                )?
                                .0
                            } else {
                                materialize_file(
                                    source,
                                    c.new.ok_or_else(|| invalid("missing target file"))?,
                                    &path,
                                )?
                            })
                            .ok_or_else(|| invalid("written bytes overflow"))?;
                        links.remember(c.hardlink.as_deref(), id, &path);
                    }
                }
            }
        }
        let report = stage.join(rel);
        ensure_dir(report.parent().unwrap())?;
        let mut w = BufWriter::new(File::create(&report)?);
        write!(
            w,
            "{{\"version\":{version},\"from\":\"{from}\",\"to\":\"{to}\",\"changes\":["
        )?;
        for (i, line) in BufReader::new(File::open(&spool)?).lines().enumerate() {
            if i > 0 {
                w.write_all(b",")?;
            }
            w.write_all(line?.as_bytes())?;
        }
        w.write_all(b"]}\n")?;
        w.flush()?;
        w.get_ref().sync_all()?;
        drop(w);
        fs::remove_file(spool)?;
        // One filesystem flush makes every payload durable before publication.
        mersync_store::sync_filesystem(&stage)?;
        fs::rename(&stage, &output)?;
        sync_dir(&parent)?;
        Ok(ExportResult {
            from,
            to,
            changes: count,
            bytes_written: bytes,
        })
    })();
    if result.is_err() && stage.exists() {
        fs::remove_dir_all(stage)?;
    }
    result
}
/// Validate an existing package's report, payload layout, file contents, and hardlink relationships.
/// Return its change count with zero bytes written, or fail if it conflicts with the requested diff.
fn verify_package(
    source: &mut dyn Source,
    from: Id,
    to: Id,
    path: &Path,
    report: &Path,
) -> Result<ExportResult> {
    let version = tree::REPORT_VERSION;
    if !fs::symlink_metadata(path)?.is_dir() || !fs::symlink_metadata(path.join("files"))?.is_dir()
    {
        return Err(invalid("package must contain real directories"));
    }
    let temp = path
        .parent()
        .unwrap()
        .join(format!(".verify-package-{}", unique()));
    let layout = temp.with_extension("layout");
    ensure_dir(&layout)?;
    let spool = temp.with_extension("ndjson");
    let mut records = BufWriter::new(File::create(&spool)?);
    let mut count = 0;
    let result = (|| {
        tree::diff(source, from, to, |c| {
            serde_json::to_writer(&mut records, &c).or_invalid()?;
            records.write_all(b"\n")?;
            count += 1;
            Ok(())
        })?;
        records.flush()?;
        let mut w = BufWriter::new(File::create(&temp)?);
        write!(
            w,
            "{{\"version\":{version},\"from\":\"{from}\",\"to\":\"{to}\",\"changes\":["
        )?;
        let mut links = HardlinkCheck::default();
        for (i, line) in BufReader::new(File::open(&spool)?).lines().enumerate() {
            let line = line?;
            let c: Change = serde_json::from_str(&line).or_invalid()?;
            if i > 0 {
                w.write_all(b",")?;
            }
            w.write_all(line.as_bytes())?;
            if c.operation != Operation::Delete {
                let p = path.join("files").join(&c.path);
                match c.kind {
                    Kind::File => {
                        let marker = layout.join(&c.path);
                        ensure_dir(marker.parent().unwrap())?;
                        File::create(marker)?;
                        if links.observe(c.hardlink.as_deref(), c.new.unwrap(), &c.path, &p)? {
                            check_file(source, c.new.unwrap(), &p, true)?;
                        }
                    }
                    Kind::Directory => {
                        ensure_dir(&layout.join(&c.path))?;
                        if !fs::symlink_metadata(p)?.is_dir() {
                            return Err(invalid("missing package directory"));
                        }
                    }
                }
            }
        }
        w.write_all(b"]}\n")?;
        w.flush()?;
        drop(w);
        let mut a = BufReader::new(File::open(&temp)?);
        let mut b = BufReader::new(File::open(path.join(report))?);
        let mut x = [0; 65536];
        let mut y = [0; 65536];
        let same = loop {
            let n = a.read(&mut x)?;
            let m = b.read(&mut y)?;
            if n != m || x[..n] != y[..m] {
                break false;
            }
            if n == 0 {
                break true;
            }
        };
        check_layout(&layout, &path.join("files"), 0)?;
        if !same {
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
    })();
    drop(records);
    if temp.exists() {
        fs::remove_file(temp)?;
    }
    fs::remove_file(spool)?;
    fs::remove_dir_all(layout)?;
    result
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
    let actual_count = fs::read_dir(actual)?.try_fold(0, |n, e| e.map(|_| n + 1))?;
    if count != actual_count {
        return Err(invalid("unexpected package payload"));
    }
    Ok(())
}

/// Count files recursively through directory pages without prefetching their objects.
/// Reject excessive depth and count overflow.
fn count_files(source: &mut dyn Source, id: Id, depth: usize) -> Result<u64> {
    if depth > MAX_DEPTH {
        return Err(invalid("tree depth limit"));
    }
    let mut d = Directory::open(source, id, false)?;
    let mut n = 0u64;
    while let Some(e) = d.next(source)? {
        let add = match e.kind {
            Kind::File => 1,
            Kind::Directory => count_files(source, e.id, depth + 1)?,
        };
        n = n
            .checked_add(add)
            .ok_or_else(|| invalid("file count overflow"))?;
    }
    Ok(n)
}
