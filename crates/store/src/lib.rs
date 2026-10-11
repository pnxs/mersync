use mersync_core::{Id, MAX_CHUNK, MAX_METADATA, Object, Result, data_id, invalid};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};
mod batch;
mod metadata;
mod pack;
pub use pack::{
    INDEX_LIST, Location, MAX_INDEX_BYTES, MAX_INDEX_LIST_BYTES, PackIndex, encode_index, index_id,
    pack_url, parse_index, parse_list,
};
static SERIAL: AtomicU64 = AtomicU64::new(0);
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
pub fn ensure_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        ensure_dir(parent)?;
    }
    if path.exists() {
        if !fs::symlink_metadata(path)?.is_dir() {
            return Err(invalid(format!("not a real directory: {}", path.display())));
        }
        return Ok(());
    }
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        ensure_dir(parent)?;
    }
    fs::create_dir(path)?;
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        sync_dir(parent)?;
    }
    Ok(())
}
pub fn lock(path: &Path) -> Result<File> {
    ensure_dir(path)?;
    let f = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .custom_flags(0x20000)
        .open(path.join("lock"))?;
    f.try_lock()
        .map_err(|e| invalid(format!("lock busy: {}: {e}", path.display())))?;
    Ok(f)
}
pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path.parent().ok_or_else(|| invalid("missing parent"))?;
    ensure_dir(parent)?;
    let tmp = parent.join(format!(".tmp-{}", unique()));
    let mut f = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    fs::rename(&tmp, path)?;
    sync_dir(parent)
}
pub fn bounded_read(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() {
        return Err(invalid("object is not a regular file"));
    }
    let mut b = Vec::new();
    OpenOptions::new()
        .read(true)
        .custom_flags(0x20000)
        .open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut b)?;
    if b.len() > limit {
        return Err(invalid("object size limit"));
    }
    Ok(b)
}
/// Published store layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    /// One file per object under `v1/objects/xx/rest`.
    V1,
    /// Objects appended to immutable packs under `v2/packs`, fetched by byte range.
    V2,
}
/// How a writer checks an object that already exists under the same ID.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Verify {
    /// Read the stored bytes back and compare them (detects store corruption).
    #[default]
    Full,
    /// Trust a stored object whose length matches; no read-back.
    Fast,
}
#[derive(Clone)]
pub struct Store {
    pub root: PathBuf,
    db: Option<std::sync::Arc<std::sync::Mutex<rusqlite::Connection>>>,
    batch: Option<std::sync::Arc<std::sync::Mutex<batch::Pending>>>,
    packs: Option<std::sync::Arc<pack::Index>>,
    writer: Option<std::sync::Arc<std::sync::Mutex<Option<pack::Writer>>>>,
    verify: Verify,
}
impl Store {
    /// Open an existing store of either layout, or create a v1 store.
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        if root.join("metadata.db").exists() {
            return Self::metadata(root);
        }
        let format = if root.join("v2").exists() {
            Format::V2
        } else {
            Format::V1
        };
        Self::create(root, format)
    }
    /// Open or create a store with the given layout; an existing store must match.
    pub fn create(root: impl Into<PathBuf>, format: Format) -> Result<Self> {
        let root = root.into();
        let other = match format {
            Format::V1 => "v2",
            Format::V2 => "v1",
        };
        if root.join(other).exists() || root.join("metadata.db").exists() {
            return Err(invalid(format!(
                "store {} already uses another layout",
                root.display()
            )));
        }
        let mut s = Self {
            root,
            db: None,
            batch: None,
            packs: None,
            writer: None,
            verify: Verify::Full,
        };
        ensure_dir(&s.root.join("private/tmp"))?;
        match format {
            Format::V1 => ensure_dir(&s.root.join("v1/objects"))?,
            Format::V2 => {
                ensure_dir(&s.root.join("v2/packs"))?;
                ensure_dir(&s.root.join("v2/refs"))?;
                let list = s.root.join(INDEX_LIST);
                if !list.exists() {
                    atomic_write(&list, b"")?;
                }
                s.packs = Some(pack::Index::open(&s.root)?);
                // Bring the lookup table up to date unless another writer is active.
                drop(s.writer_lock());
            }
        }
        Ok(s)
    }
    pub fn format(&self) -> Format {
        if self.packs.is_some() {
            Format::V2
        } else {
            Format::V1
        }
    }
    /// Select how existing objects are checked before reuse.
    pub fn with_verify(mut self, verify: Verify) -> Self {
        self.verify = verify;
        self
    }
    fn refs(&self) -> PathBuf {
        self.root.join(match self.format() {
            Format::V1 => "v1/refs",
            Format::V2 => "v2/refs",
        })
    }
    /// Compare an existing object of `len` bytes with `b` according to the verify mode.
    fn check_existing(
        &self,
        len: u64,
        read: impl FnOnce() -> Result<Vec<u8>>,
        b: &[u8],
    ) -> Result<()> {
        if len != b.len() as u64 || (self.verify == Verify::Full && read()? != b) {
            return Err(invalid("existing object corruption"));
        }
        Ok(())
    }
    /// Location of an object inside a published v2 pack.
    pub fn locate(&self, id: Id) -> Result<Option<Location>> {
        if self.packs.is_none() {
            return Ok(None);
        }
        self.pack_locate(id)
    }
    /// v1 object path; v2 stores keep objects in packs (see `locate`).
    pub fn path(&self, id: Id) -> PathBuf {
        let h = id.to_string();
        self.root.join("v1/objects").join(&h[..2]).join(&h[2..])
    }
    pub fn read(&self, id: Id, limit: usize) -> Result<Vec<u8>> {
        if self.db.is_some() {
            return self.db_read(id, limit);
        }
        if self.packs.is_some() {
            return self
                .pack_read(id, limit)?
                .ok_or_else(|| invalid(format!("missing object {id}")));
        }
        if let Some(bytes) = self.pending_read(id, limit)? {
            return Ok(bytes);
        }
        let path = self.path(id);
        if !fs::symlink_metadata(path.parent().unwrap())?.is_dir() {
            return Err(invalid("unsafe object prefix"));
        }
        bounded_read(&path, limit)
    }
    pub fn object(&self, id: Id) -> Result<Object> {
        Object::decode(&self.read(id, MAX_METADATA)?, id)
    }
    pub fn data(&self, id: Id, length: u64) -> Result<Vec<u8>> {
        if length > MAX_CHUNK as u64 {
            return Err(invalid("chunk length limit"));
        }
        let b = self.read(id, MAX_CHUNK)?;
        if b.len() as u64 != length || data_id(&b) != id {
            return Err(invalid("chunk digest/length mismatch"));
        }
        Ok(b)
    }
    fn put(&self, id: Id, b: &[u8]) -> Result<()> {
        if self.db.is_some() {
            return self.db_put(id, b);
        }
        if self.packs.is_some() {
            return self.pack_put(id, b);
        }
        if self.batch.is_some() {
            return self.batch_put(id, b);
        }
        let path = self.path(id);
        ensure_dir(path.parent().unwrap())?;
        if let Ok(meta) = fs::symlink_metadata(&path) {
            if !meta.is_file() {
                return Err(invalid("object is not a regular file"));
            }
            return self.check_existing(meta.len(), || self.read(id, b.len()), b);
        }
        let tmp = self.root.join("private/tmp").join(unique());
        let mut f = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        f.write_all(b)?;
        f.sync_all()?;
        match fs::hard_link(&tmp, &path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if self.read(id, b.len())? != b {
                    return Err(invalid("concurrent object corruption"));
                }
            }
            Err(e) => return Err(e.into()),
        }
        fs::remove_file(tmp)?;
        sync_dir(path.parent().unwrap())?;
        Ok(())
    }
    pub fn put_object(&self, o: &Object) -> Result<Id> {
        let b = o.encode()?;
        let id = mersync_core::hash(o.tag(), &b);
        self.put(id, &b)?;
        Ok(id)
    }
    pub fn import_object(&self, id: Id, b: &[u8]) -> Result<Object> {
        let o = Object::decode(b, id)?;
        self.put(id, b)?;
        Ok(o)
    }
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
    pub fn latest(&self) -> Result<Id> {
        parse_ref(&bounded_read(&self.refs().join("latest"), 65)?)
    }
    /// Whether a `latest` ref has been published.
    pub fn has_latest(&self) -> bool {
        self.refs().join("latest").exists()
    }
    pub fn pending(&self, id: Id) -> Result<()> {
        if self.db.is_some() {
            return self.db_ref("pending", id, true);
        }
        atomic_write(
            &self.root.join("private/pending").join(id.to_string()),
            format!("{id}\n").as_bytes(),
        )
    }
    pub fn clear_pending(&self, id: Id) -> Result<()> {
        if self.db.is_some() {
            return self.db_ref("pending", id, false);
        }
        let path = self.root.join("private/pending").join(id.to_string());
        match fs::remove_file(&path) {
            Ok(()) => sync_dir(path.parent().unwrap()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
    pub fn retain(&self, id: Id, content: bool) -> Result<()> {
        self.flush_publication()?;
        if self.db.is_some() {
            return self.db_ref("retained", id, true);
        }
        let dir = if content { "retained" } else { "import-roots" };
        atomic_write(
            &self.root.join("private").join(dir).join(id.to_string()),
            format!("{id}\n").as_bytes(),
        )
    }
    pub fn publish_ref(&self, id: Id) -> Result<()> {
        self.flush_publication()?;
        atomic_write(
            &self.root.join("private/retained").join(id.to_string()),
            format!("{id}\n").as_bytes(),
        )?;
        atomic_write(&self.refs().join("latest"), format!("{id}\n").as_bytes())
    }
}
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
    fn immutable_and_corrupt() {
        let t = tempfile::tempdir().unwrap();
        let s = Store::new(t.path()).unwrap();
        let id = s.put_data(b"hello").unwrap();
        assert_eq!(s.put_data(b"hello").unwrap(), id);
        fs::write(s.path(id), b"wrong").unwrap();
        assert!(s.data(id, 5).is_err());
        assert!(s.put_data(b"hello").is_err());
    }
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
