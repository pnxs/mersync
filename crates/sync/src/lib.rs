pub mod gc;
pub mod tree;
use mersync_core::{Id, Kind, MAX_DEPTH, Metadata, Object, Result, invalid};
use mersync_store::{atomic_write, bounded_read, ensure_dir, lock, sync_dir, unique};
use mersync_transport::Source;
use std::{
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, BufWriter, Read, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Component, Path, PathBuf},
};
use tree::{Change, Directory, Operation};

fn json_error(e: serde_json::Error) -> mersync_core::Error {
    invalid(e.to_string())
}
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
    File::open(path)?.sync_all()?;
    Ok(())
}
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
pub fn materialize_file(source: &mut dyn Source, id: Id, path: &Path) -> Result<u64> {
    let (size, digest, root, metadata) = file_object(source, id)?;
    ensure_dir(path.parent().unwrap())?;
    let mut f = OpenOptions::new().create_new(true).write(true).open(path)?;
    let mut hash = mersync_core::file_hasher();
    let mut written = 0u64;
    if let Some(root) = root {
        let (bytes, _) = tree::chunks(source, root, |source, id, n| {
            written = written
                .checked_add(n)
                .ok_or_else(|| invalid("file length overflow"))?;
            if written > size {
                return Err(invalid("chunk tree exceeds file size"));
            }
            let b = source.data(id, n)?;
            f.write_all(&b)?;
            hash.update(&b);
            Ok(())
        })?;
        if bytes != size {
            return Err(invalid("chunk tree total/file length mismatch"));
        }
    }
    if written != size || Id(*hash.finalize().as_bytes()) != digest {
        return Err(invalid("reconstructed file digest/length mismatch"));
    }
    f.sync_all()?;
    apply_metadata(path, &metadata, true)?;
    Ok(written)
}
fn materialize_dir(source: &mut dyn Source, id: Id, path: &Path, depth: usize) -> Result<u64> {
    if depth > MAX_DEPTH {
        return Err(invalid("tree depth limit"));
    }
    ensure_dir(path)?;
    let mut dir = Directory::new(source, id)?;
    let mut bytes = 0u64;
    while let Some(e) = dir.next(source)? {
        let p = path.join(e.name);
        let n = match e.kind {
            Kind::Directory => materialize_dir(source, e.id, &p, depth + 1)?,
            Kind::File => materialize_file(source, e.id, &p)?,
        };
        bytes = bytes
            .checked_add(n)
            .ok_or_else(|| invalid("written bytes overflow"))?;
    }
    apply_metadata(path, &dir.metadata, false)?;
    sync_dir(path)?;
    Ok(bytes)
}
pub fn active_root(output: &Path) -> Result<Option<Id>> {
    let pointer = output.join("active");
    let target = match fs::read_link(&pointer) {
        Ok(p) => p,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut c = target.components();
    if c.next() != Some(Component::Normal(std::ffi::OsStr::new("generations"))) {
        return Err(invalid("invalid active pointer"));
    }
    let Some(Component::Normal(hash)) = c.next() else {
        return Err(invalid("invalid active pointer"));
    };
    if c.next().is_some() {
        return Err(invalid("invalid active pointer"));
    }
    Ok(Some(
        hash.to_str()
            .ok_or_else(|| invalid("invalid active hash"))?
            .parse()?,
    ))
}
#[derive(serde::Serialize, serde::Deserialize)]
struct Journal {
    target: Id,
    staging: String,
}
#[derive(serde::Serialize)]
pub struct SyncResult {
    pub target: Id,
    pub previous: Option<Id>,
    pub bytes_written: u64,
    pub changed_files: u64,
    pub unchanged: bool,
}
pub fn sync_snapshot(
    source: &mut dyn Source,
    target: Id,
    state: &Path,
    output: &Path,
) -> Result<SyncResult> {
    ensure_dir(state)?;
    ensure_dir(output)?;
    let _state_lock = lock(state)?;
    let _output_lock = lock(output)?;
    let state = state.canonicalize()?;
    let output = output.canonicalize()?;
    if state.starts_with(&output) || output.starts_with(&state) {
        return Err(invalid("state/output must not overlap"));
    }
    let (root, _) = tree::snapshot(source, target)?;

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
    let previous = active_root(&output)?;
    let journal_path = state.join("journal.json");
    // A stale journal never changes the authoritative active pointer. Staging is private to this tool.
    if journal_path.exists() {
        let journal: Journal =
            serde_json::from_slice(&bounded_read(&journal_path, 65536)?).map_err(json_error)?;
        source.clear_pending(journal.target)?;
        if !journal.staging.starts_with(".staging-")
            || journal.staging.contains('/')
            || journal.staging.contains('\\')
        {
            return Err(invalid("invalid activation journal"));
        }
        let stage = output.join("generations").join(journal.staging);
        if stage.exists() {
            if !fs::symlink_metadata(&stage)?.is_dir() {
                return Err(invalid("unsafe stale staging"));
            }
            fs::remove_dir_all(stage)?;
            sync_dir(&output.join("generations"))?;
        }
        fs::remove_file(&journal_path)?;
        sync_dir(&state)?;
    }
    if previous == Some(target) {
        source.retain(target, true)?;
        source.clear_pending(target)?;
        return Ok(SyncResult {
            target,
            previous,
            bytes_written: 0,
            changed_files: 0,
            unchanged: true,
        });
    }
    ensure_dir(&output.join("generations"))?;
    let generation = output.join("generations").join(target.to_string());
    let mut changed_files = 0;
    if let Some(old) = previous {
        tree::diff(source, old, target, |c| {
            if c.kind == Kind::File {
                changed_files += 1;
            }
            Ok(())
        })?;
    } else {
        changed_files = count_files(source, root, 0)?;
    }
    source.pending(target)?;
    let bytes = if generation.exists() {
        verify_tree(source, target, &generation)?;
        0
    } else {
        let staging = format!(".staging-{}", unique());
        let stage = output.join("generations").join(&staging);
        atomic_write(
            &journal_path,
            &serde_json::to_vec(&Journal { target, staging }).map_err(json_error)?,
        )?;
        let n = materialize_dir(source, root, &stage, 0)?;
        fs::rename(&stage, &generation)?;
        sync_dir(&output.join("generations"))?;
        n
    };
    source.retain(target, true)?;
    let temp = output.join(format!(".active-{}", unique()));
    std::os::unix::fs::symlink(Path::new("generations").join(target.to_string()), &temp)?;
    fs::rename(temp, output.join("active"))?;
    sync_dir(&output)?;
    source.clear_pending(target)?;
    // Record generation roots in the cache before releasing its writer lock; callers protect pending roots too.
    if journal_path.exists() {
        fs::remove_file(journal_path)?;
        sync_dir(&state)?;
    }
    Ok(SyncResult {
        target,
        previous,
        bytes_written: bytes,
        changed_files,
        unchanged: false,
    })
}
fn check_file(source: &mut dyn Source, id: Id, path: &Path) -> Result<()> {
    let (size, digest, tree, metadata) = file_object(source, id)?;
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
    let mut f = OpenOptions::new()
        .read(true)
        .custom_flags(0x20000)
        .open(path)?;
    let mut h = mersync_core::file_hasher();
    let mut buf = [0u8; 65536];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    if Id(*h.finalize().as_bytes()) != digest {
        return Err(invalid(format!("file digest mismatch: {}", path.display())));
    }
    if let Some(root) = tree {
        let (n, _) = tree::chunks(source, root, |_, _, _| Ok(()))?;
        if n != size {
            return Err(invalid("chunk manifest size mismatch"));
        }
    }
    Ok(())
}
fn check_dir(source: &mut dyn Source, id: Id, path: &Path, depth: usize) -> Result<()> {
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
    let mut expected = 0;
    while let Some(e) = d.next(source)? {
        expected += 1;
        let p = path.join(e.name);
        match e.kind {
            Kind::Directory => check_dir(source, e.id, &p, depth + 1)?,
            Kind::File => check_file(source, e.id, &p)?,
        }
    }
    let actual = fs::read_dir(path)?.try_fold(0, |n, e| e.map(|_| n + 1))?;
    if actual != expected {
        return Err(invalid(format!(
            "unexpected directory entries: {}",
            path.display()
        )));
    }
    Ok(())
}
pub fn verify_tree(source: &mut dyn Source, target: Id, path: &Path) -> Result<()> {
    let (root, _) = tree::snapshot(source, target)?;
    check_dir(source, root, path, 0)
}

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
    source.retain(from, false)?;
    source.retain(to, false)?;
    if output.exists() {
        return verify_package(source, from, to, &output, rel);
    }
    let stage = parent.join(format!(".mersync-package-{}", unique()));
    ensure_dir(&stage.join("files"))?;
    let result = (|| {
        let spool = stage.join(".changes.ndjson");
        let mut w = BufWriter::new(File::create(&spool)?);
        let mut count = 0u64;
        tree::diff(source, from, to, |c| {
            serde_json::to_writer(&mut w, &c).map_err(json_error)?;
            w.write_all(b"\n")?;
            count += 1;
            Ok(())
        })?;
        w.flush()?;
        drop(w);
        let mut bytes = 0u64;
        for line in BufReader::new(File::open(&spool)?).lines() {
            let c: Change = serde_json::from_str(&line?).map_err(json_error)?;
            if c.operation != Operation::Delete {
                let path = stage.join("files").join(&c.path);
                match c.kind {
                    Kind::Directory => ensure_dir(&path)?,
                    Kind::File => {
                        bytes = bytes
                            .checked_add(materialize_file(
                                source,
                                c.new.ok_or_else(|| invalid("missing target file"))?,
                                &path,
                            )?)
                            .ok_or_else(|| invalid("written bytes overflow"))?;
                    }
                }
            }
        }
        let report = stage.join(rel);
        ensure_dir(report.parent().unwrap())?;
        let mut w = BufWriter::new(File::create(&report)?);
        write!(
            w,
            "{{\"version\":1,\"from\":\"{from}\",\"to\":\"{to}\",\"changes\":["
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
        fsync_tree(&stage)?;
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
fn fsync_tree(path: &Path) -> Result<()> {
    for e in fs::read_dir(path)? {
        let e = e?;
        if e.file_type()?.is_dir() {
            fsync_tree(&e.path())?;
        } else if e.file_type()?.is_file() {
            File::open(e.path())?.sync_all()?;
        } else {
            return Err(invalid("unsafe staging entry"));
        }
    }
    sync_dir(path)
}
fn verify_package(
    source: &mut dyn Source,
    from: Id,
    to: Id,
    path: &Path,
    report: &Path,
) -> Result<ExportResult> {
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
            serde_json::to_writer(&mut records, &c).map_err(json_error)?;
            records.write_all(b"\n")?;
            count += 1;
            Ok(())
        })?;
        records.flush()?;
        let mut w = BufWriter::new(File::create(&temp)?);
        write!(
            w,
            "{{\"version\":1,\"from\":\"{from}\",\"to\":\"{to}\",\"changes\":["
        )?;
        for (i, line) in BufReader::new(File::open(&spool)?).lines().enumerate() {
            let line = line?;
            let c: Change = serde_json::from_str(&line).map_err(json_error)?;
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
                        check_file(source, c.new.unwrap(), &p)?;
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

fn count_files(source: &mut dyn Source, id: Id, depth: usize) -> Result<u64> {
    if depth > MAX_DEPTH {
        return Err(invalid("tree depth limit"));
    }
    let mut d = Directory::new(source, id)?;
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
