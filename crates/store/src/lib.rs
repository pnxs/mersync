use mersync_core::{Id, MAX_CHUNK, MAX_METADATA, Object, Result, check_chunk, data_id, invalid};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};
mod config;
mod downloads;
pub use downloads::Downloads;
mod lookup;
pub use config::{STORE_CONFIG, StoreConfig};
mod metadata;
mod pack;
pub use lookup::{LOOKUP_REF, LookupNode, MAX_LOOKUP_BYTES, lookup_url, parse_lookup_ref};
mod refs;
pub use pack::{
    INDEX_LIST, Location, MAX_INDEX_BYTES, MAX_INDEX_LIST_BYTES, PackIndex, pack_url, parse_index,
    parse_list,
};
pub use refs::{NamedRef, RefCatalog, validate_ref_name};
static SERIAL: AtomicU64 = AtomicU64::new(0);

/// Generate a temporary-name suffix from the process ID, timestamp, and process-local counter.
pub fn unique() -> String {
    format!(
        "{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
        SERIAL.fetch_add(1, Ordering::Relaxed)
    )
}
/// Sync a directory so changes to its entries are persisted.
pub fn sync_dir(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

/// Flush all dirty data of the filesystem containing `path` with one `syncfs` call.
/// Cheaper than syncing many files individually; used at commit barriers.
pub fn sync_filesystem(path: &Path) -> Result<()> {
    use std::os::fd::AsRawFd;
    let f = File::open(path)?;
    // SAFETY: the descriptor is valid for the lifetime of `f`.
    if unsafe { libc::syncfs(f.as_raw_fd()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

/// Create missing directories and sync their parent entries.
/// Reject existing path components that are symlinks or are not directories.
pub fn ensure_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        ensure_dir(parent)?;
    }
    match fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => return Ok(()),
        Ok(_) => return Err(invalid(format!("not a real directory: {}", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    fs::create_dir(path)?;
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        sync_dir(parent)?;
    }
    Ok(())
}

/// Open a file for reading without following a final symlink.
pub fn open_nofollow(path: impl AsRef<Path>) -> std::io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
}

/// Whether a directory entry is an `atomic_write` temporary left behind by a crash.
fn is_tmp(e: &fs::DirEntry) -> bool {
    e.file_name().to_string_lossy().starts_with(".tmp-")
}

/// Remove a file; returns whether it existed.
pub fn remove_if_present(path: &Path) -> Result<bool> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Atomically write a ref file: a lowercase hash and a newline.
pub fn write_ref(path: &Path, id: Id) -> Result<()> {
    atomic_write(path, format!("{id}\n").as_bytes())
}

/// Create `path` if needed and lock it exclusively without blocking.
fn lock_file(path: &Path) -> Result<File> {
    let f = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    f.try_lock()
        .map_err(|e| invalid(format!("lock busy: {}: {e}", path.display())))?;
    Ok(f)
}

/// Lock the `lock` file inside directory `path`.
pub fn lock(path: &Path) -> Result<File> {
    ensure_dir(path)?;
    lock_file(&path.join("lock"))
}

/// Convert a SQLite error into a store error with database context.
fn sql(e: rusqlite::Error) -> mersync_core::Error {
    invalid(format!("database: {e}"))
}

/// Decode a database ID blob, rejecting lengths other than 32 bytes.
fn blob_id(b: Vec<u8>) -> Result<Id> {
    Ok(Id(b
        .try_into()
        .map_err(|_| invalid("invalid database ID"))?))
}

/// Run a query whose first column is an object ID and collect the IDs.
fn query_ids<C: FromIterator<Id>>(
    c: &rusqlite::Connection,
    sql_text: &str,
    args: impl rusqlite::Params,
) -> Result<C> {
    let mut stmt = c.prepare(sql_text).map_err(sql)?;
    stmt.query_map(args, |r| r.get::<_, Vec<u8>>(0))
        .map_err(sql)?
        .map(|r| blob_id(r.map_err(sql)?))
        .collect()
}

/// Pack ID bytes, offset and length as read from three database columns.
type LocationRow = (Vec<u8>, u64, u32);
/// Read a location from three consecutive database columns starting at `at`.
fn location_row(row: &rusqlite::Row<'_>, at: usize) -> rusqlite::Result<LocationRow> {
    Ok((row.get(at)?, row.get(at + 1)?, row.get(at + 2)?))
}
/// Convert a database location row, validating the pack ID length.
fn to_location((pack, offset, length): LocationRow) -> Result<Location> {
    Ok(Location {
        pack: blob_id(pack)?,
        offset,
        length,
    })
}

/// Replace a file atomically using a temporary file in the same directory.
/// Sync the file before renaming it and the parent directory after the rename.
pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path.parent().ok_or_else(|| invalid("missing parent"))?;
    ensure_dir(parent)?;
    write_synced(path, bytes)?;
    sync_dir(parent)
}

/// Write a file durably through a synced temporary file, without syncing its directory.
fn write_synced(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_file_name(format!(".tmp-{}", unique()));
    let mut f = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Remove a file and sync its directory; returns whether it existed.
fn remove_durable(path: &Path) -> Result<bool> {
    let removed = remove_if_present(path)?;
    if removed {
        sync_dir(path.parent().ok_or_else(|| invalid("missing parent"))?)?;
    }
    Ok(removed)
}

/// A private temporary directory of a store, removed when dropped.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn path(&self) -> &Path {
        &self.0
    }

    /// Remove the directory, reporting failure (dropping ignores it).
    pub fn close(mut self) -> Result<()> {
        fs::remove_dir_all(std::mem::take(&mut self.0))?;
        Ok(())
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if !self.0.as_os_str().is_empty() {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}

/// Read a regular file without following a final symlink.
/// Return an error if its contents exceed `limit` bytes.
pub fn bounded_read(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() {
        return Err(invalid("object is not a regular file"));
    }
    let mut b = Vec::new();
    open_nofollow(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut b)?;
    if b.len() > limit {
        return Err(invalid("object size limit"));
    }
    Ok(b)
}

/// A root a client cache keeps metadata for; each role holds at most one snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Root {
    /// The snapshot installed in the directory.
    Installed,
    /// The target of the latest export, the baseline of the next one.
    Exported,
}

impl Root {
    pub const ALL: [Root; 2] = [Root::Installed, Root::Exported];
    /// Return the database reference kind used for this cache root role.
    fn kind(self) -> &'static str {
        match self {
            Root::Installed => "installed",
            Root::Exported => "exported",
        }
    }
}

/// How a writer checks an object that already exists under the same ID.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Verify {
    /// Read the stored bytes back and compare them (detects store corruption).
    #[default]
    Full,
    /// Trust a stored object whose length matches; no read-back.
    Fast,
}

/// A published pack store (`Store::new`) or a client metadata cache
/// (`Store::metadata`).
#[derive(Clone)]
pub struct Store {
    pub root: PathBuf,
    db: Option<std::sync::Arc<std::sync::Mutex<rusqlite::Connection>>>,
    packs: Option<std::sync::Arc<pack::Index>>,
    writer: Option<std::sync::Arc<std::sync::Mutex<Option<pack::Writer>>>>,
    config: StoreConfig,
}

impl Store {
    /// Open an existing published store, rejecting typos rather than creating one.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        if !root.join(INDEX_LIST).is_file() {
            return Err(invalid(format!(
                "not a published store: {}",
                root.display()
            )));
        }
        Self::new(root)
    }

    /// Open or create a published pack store.
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        let existing = root.join(INDEX_LIST).exists();
        if !existing && root.join("private/index.db").exists() {
            return Err(invalid("unsupported or incomplete store layout"));
        }
        let config = if existing || root.join(STORE_CONFIG).exists() {
            StoreConfig::load(&root)?
        } else {
            StoreConfig::default()
        };
        if root.join("metadata.db").exists() {
            return Err(invalid(format!(
                "{} is a client metadata directory, not a store",
                root.display()
            )));
        }
        ensure_dir(&root.join("private/tmp"))?;
        if !existing {
            config.write(&root)?;
        }
        // Install Apache's directory-level deny rule on new and existing stores.
        // Preserve administrator configuration, but never follow a symlink here.
        let access = root.join("private/.htaccess");
        match fs::symlink_metadata(&access) {
            Ok(meta) if meta.is_file() => {}
            Ok(_) => return Err(invalid("private/.htaccess is not a regular file")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                atomic_write(&access, include_bytes!("private.htaccess"))?;
            }
            Err(e) => return Err(e.into()),
        }
        ensure_dir(&root.join("v1/packs"))?;
        ensure_dir(&root.join("v1/refs"))?;
        let list = root.join(INDEX_LIST);
        if !list.exists() {
            atomic_write(&list, b"")?;
        }
        let s = Self {
            packs: Some(pack::Index::open(&root)?),
            root,
            db: None,
            writer: None,
            config,
        };
        // Bring the lookup table up to date unless another writer is active.
        drop(s.writer_lock());
        Ok(s)
    }

    /// Select how existing objects are checked before reuse.
    pub fn with_verify(mut self, verify: Verify) -> Self {
        self.config.verify_existing = verify;
        self
    }

    /// Create a uniquely named directory under `private/tmp`.
    pub fn temp_dir(&self, prefix: &str) -> Result<TempDir> {
        let path = self
            .root
            .join("private/tmp")
            .join(format!("{prefix}-{}", unique()));
        ensure_dir(&path)?;
        Ok(TempDir(path))
    }

    /// Return the directory containing published v1 references.
    fn refs(&self) -> PathBuf {
        self.root.join("v1/refs")
    }

    /// Compare an existing object of `len` bytes with `b` according to the verify mode.
    fn check_existing(
        &self,
        len: u64,
        read: impl FnOnce() -> Result<Vec<u8>>,
        b: &[u8],
    ) -> Result<()> {
        if len != b.len() as u64 || (self.config.verify_existing == Verify::Full && read()? != b) {
            return Err(invalid("existing object corruption"));
        }
        Ok(())
    }

    /// Location of an object inside a published pack.
    pub fn locate(&self, id: Id) -> Result<Option<Location>> {
        match &self.packs {
            Some(index) => index.get(id),
            None => Ok(None),
        }
    }

    /// Read raw object bytes from the active backend, including an unpublished batch.
    /// Fail if the object is missing or exceeds `limit`; this does not verify its digest.
    pub fn read(&self, id: Id, limit: usize) -> Result<Vec<u8>> {
        if self.db.is_some() {
            return self.db_read(id, limit);
        }
        self.pack_read(id, limit)?
            .ok_or_else(|| invalid(format!("missing object {id}")))
    }

    /// Read and decode a metadata object, checking its size, encoding, and digest.
    pub fn object(&self, id: Id) -> Result<Object> {
        Object::decode(&self.read(id, MAX_METADATA)?, id)
    }

    /// Read a content chunk and verify its digest and exact expected `length`.
    /// Reject lengths above the maximum chunk size.
    pub fn data(&self, id: Id, length: u64) -> Result<Vec<u8>> {
        if length > MAX_CHUNK as u64 {
            return Err(invalid("chunk length limit"));
        }
        let b = self.read(id, length as usize)?;
        check_chunk(id, length, &b)?;
        Ok(b)
    }

    /// Write object bytes through the active metadata or pack backend.
    fn put(&self, id: Id, b: &[u8]) -> Result<()> {
        if self.db.is_some() {
            return self.db_put(id, b);
        }
        self.pack_put(id, b)
    }

    /// Encode and store a metadata object, returning its content-derived ID.
    pub fn put_object(&self, o: &Object) -> Result<Id> {
        let (b, id) = o.encode_with_id()?;
        self.put(id, &b)?;
        Ok(id)
    }

    /// Validate encoded metadata against `id`, store it, and return the decoded object.
    pub fn import_object(&self, id: Id, b: &[u8]) -> Result<Object> {
        let o = Object::decode(b, id)?;
        self.put(id, b)?;
        Ok(o)
    }

    /// Store a nonempty content chunk and return its content-derived ID.
    /// Reject metadata-cache backends and chunks larger than the chunk size limit.
    pub fn put_data(&self, b: &[u8]) -> Result<Id> {
        if self.db.is_some() {
            return Err(invalid("metadata database cannot store file contents"));
        }
        if b.is_empty() || b.len() > MAX_CHUNK {
            return Err(invalid("chunk size limit"));
        }
        let id = data_id(b);
        self.put(id, b)?;
        Ok(id)
    }

    /// Read the latest published snapshot ID, failing if the reference is absent or malformed.
    pub fn latest(&self) -> Result<Id> {
        parse_ref(&bounded_read(&self.refs().join("latest"), 65)?)
    }
    /// Whether a `latest` ref has been published.
    pub fn has_latest(&self) -> bool {
        self.refs().join("latest").exists()
    }
    /// The latest published snapshot, or `None` before the first publication.
    pub fn latest_opt(&self) -> Result<Option<Id>> {
        if self.has_latest() {
            self.latest().map(Some)
        } else {
            Ok(None)
        }
    }
    /// Marker file of a root being downloaded into a published store.
    fn pending_path(&self, id: Id) -> PathBuf {
        self.root.join("private/pending").join(id.to_string())
    }
    /// Marker file of a root protected from GC in a published store.
    fn retained_path(&self, id: Id) -> PathBuf {
        self.root.join("private/retained").join(id.to_string())
    }
    /// Mark a root as being downloaded; GC refuses to run until it is cleared.
    pub fn pending(&self, id: Id) -> Result<()> {
        if self.db.is_some() {
            return self.db_ref("pending", id, true);
        }
        write_ref(&self.pending_path(id), id)
    }

    /// Remove a root's pending-download marker, succeeding if it is already absent.
    pub fn clear_pending(&self, id: Id) -> Result<()> {
        if self.db.is_some() {
            return self.db_ref("pending", id, false);
        }
        remove_durable(&self.pending_path(id))?;
        Ok(())
    }

    /// Protect a published root and its content from store GC.
    pub fn retain(&self, id: Id) -> Result<()> {
        self.retain_ref(id)?;
        self.write_ref_catalog()
    }

    /// `retain` without refreshing the public catalog.
    fn retain_ref(&self, id: Id) -> Result<()> {
        if self.db.is_some() {
            return Err(invalid("a metadata cache keeps roots with set_root"));
        }
        self.flush_publication()?;
        write_ref(&self.retained_path(id), id)
    }

    /// Release a retained snapshot. The caller must hold the writer lock.
    /// The latest snapshot cannot be released; its content is always protected.
    pub fn forget(&self, id: Id) -> Result<bool> {
        if self.is_metadata() {
            return Err(invalid(
                "cannot forget published snapshots in a metadata cache",
            ));
        }
        if self.has_latest() && self.latest()? == id {
            return Err(invalid("cannot forget the latest snapshot"));
        }
        let removed = remove_durable(&self.retained_path(id))?;
        self.write_ref_catalog()?;
        Ok(removed)
    }

    /// Make `id` the only snapshot a metadata cache keeps for `root`; the previous one
    /// becomes collectable.
    pub fn set_root(&self, root: Root, id: Id) -> Result<()> {
        self.replace_refs(root.kind(), id)
    }

    /// Flush pending objects, retain `id`, and atomically publish it as the latest root.
    pub fn publish_ref(&self, id: Id) -> Result<()> {
        self.retain_ref(id)?;
        self.ensure_lookup()?;
        write_ref(&self.refs().join("latest"), id)?;
        self.write_ref_catalog()
    }

    /// List roots protected by `retain` on a published store, or by `set_root` in a cache.
    pub fn retained(&self) -> Result<Vec<Id>> {
        if self.db.is_some() {
            let mut roots = vec![];
            for root in Root::ALL {
                roots.extend(self.metadata_refs(root.kind())?);
            }
            return Ok(roots);
        }
        let dir = self.root.join("private/retained");
        if !dir.exists() {
            return Ok(vec![]);
        }
        let mut roots = vec![];
        for e in fs::read_dir(dir)? {
            let e = e?;
            if !is_tmp(&e) {
                roots.push(parse_ref(&bounded_read(&e.path(), 65)?)?);
            }
        }
        Ok(roots)
    }

    /// Whether a download is in progress (see `pending`).
    pub fn has_pending(&self) -> Result<bool> {
        if self.db.is_some() {
            return Ok(!self.metadata_refs("pending")?.is_empty());
        }
        let dir = self.root.join("private/pending");
        if !dir.exists() {
            return Ok(false);
        }
        for e in fs::read_dir(dir)? {
            if !is_tmp(&e?) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// A publication batch: objects are appended to one temporary pack that becomes
    /// durable and reachable when a reference is published (or a pack bound is
    /// reached). The caller must hold the writer lock. Dropping the last handle of an
    /// unpublished batch discards its pack.
    pub fn publication_batch(&self) -> Result<Self> {
        if self.packs.is_none() || self.writer.is_some() {
            return Err(invalid("invalid publication batch backend"));
        }
        let mut s = self.clone();
        s.writer = Some(std::sync::Arc::new(std::sync::Mutex::new(None)));
        Ok(s)
    }

    /// Make the current batch's pending pack durable and discoverable through its index.
    /// Do nothing for a metadata cache or when no pack is pending; no snapshot ref is changed.
    pub fn flush_publication(&self) -> Result<()> {
        if self.packs.is_some() {
            self.flush_pack()?;
        }
        Ok(())
    }
}

/// Parse exactly one lowercase hexadecimal ID followed by a newline.
pub fn parse_ref(b: &[u8]) -> Result<Id> {
    if b.len() != 65 || b[64] != b'\n' {
        return Err(invalid("invalid ref: expected lowercase hash and newline"));
    }
    std::str::from_utf8(&b[..64])
        .map_err(|_| invalid("invalid ref text"))?
        .parse()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn crash_temporaries_are_not_pending_or_retained_roots() {
        let t = tempfile::tempdir().unwrap();
        let s = Store::new(t.path()).unwrap();
        for dir in ["private/pending", "private/retained"] {
            ensure_dir(&t.path().join(dir)).unwrap();
            fs::write(t.path().join(dir).join(".tmp-1"), b"partial").unwrap();
        }
        assert!(!s.has_pending().unwrap());
        assert!(s.retained().unwrap().is_empty());
        let id = s.put_data(b"x").unwrap();
        s.pending(id).unwrap();
        assert!(s.has_pending().unwrap());
    }

    #[test]
    fn private_access_file_is_installed_preserved_and_restored() {
        let t = tempfile::tempdir().unwrap();
        let s = Store::new(t.path()).unwrap();
        let access = t.path().join("private/.htaccess");
        assert_eq!(
            fs::read(&access).unwrap(),
            include_bytes!("private.htaccess")
        );
        assert!(
            fs::read_to_string(&access)
                .unwrap()
                .contains("Require all denied")
        );
        fs::write(&access, b"# Custom policy\nRequire all denied\n").unwrap();
        Store::open(t.path()).unwrap();
        assert_eq!(
            fs::read(&access).unwrap(),
            b"# Custom policy\nRequire all denied\n"
        );
        fs::remove_file(&access).unwrap();
        Store::open(t.path()).unwrap();
        assert_eq!(
            fs::read(&access).unwrap(),
            include_bytes!("private.htaccess")
        );
        // Reject symlinks without changing their targets.
        fs::remove_file(&access).unwrap();
        let target = t.path().join("custom");
        fs::write(&target, b"untouched").unwrap();
        std::os::unix::fs::symlink(&target, &access).unwrap();
        assert!(Store::open(&s.root).is_err());
        assert_eq!(fs::read(target).unwrap(), b"untouched");
    }
    /// Return the path of a published pack in a test store.
    fn root_pack(s: &Store, pack: Id) -> PathBuf {
        s.root.join(pack_url(pack, "pack"))
    }
    /// Check that duplicate writes reuse objects and corrupted bytes fail reads and reuse.
    #[test]
    fn immutable_and_corrupt() {
        let t = tempfile::tempdir().unwrap();
        let s = Store::new(t.path()).unwrap();
        let id = s.put_data(b"hello").unwrap();
        assert_eq!(s.put_data(b"hello").unwrap(), id);
        let loc = s.locate(id).unwrap().unwrap();
        let pack = root_pack(&s, loc.pack);
        use std::os::unix::fs::FileExt;
        File::options()
            .write(true)
            .open(pack)
            .unwrap()
            .write_all_at(b"wrong", loc.offset)
            .unwrap();
        assert!(s.data(id, 5).is_err());
        assert!(s.put_data(b"hello").is_err());
    }
    /// Check exclusive locking and publication of a readable snapshot reference.
    #[test]
    fn locks_and_refs() {
        let t = tempfile::tempdir().unwrap();
        let _l = lock(t.path()).unwrap();
        assert!(lock(t.path()).is_err());
        let s = Store::new(t.path()).unwrap();
        let o = Object::Snapshot {
            root: Id([1; 32]),
            params: Default::default(),
            hardlinks: false,
        };
        let id = s.put_object(&o).unwrap();
        s.publish_ref(id).unwrap();
        assert_eq!(s.latest().unwrap(), id);
        assert_eq!(s.object(id).unwrap(), o);
    }
}
