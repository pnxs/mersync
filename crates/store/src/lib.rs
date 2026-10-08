use mersync_core::{Id, MAX_CHUNK, MAX_METADATA, Object, Result, data_id, invalid};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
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
#[derive(Clone)]
pub struct Store {
    pub root: PathBuf,
}
impl Store {
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        let s = Self { root: root.into() };
        ensure_dir(&s.root.join("v1/objects"))?;
        ensure_dir(&s.root.join("private/tmp"))?;
        Ok(s)
    }
    pub fn path(&self, id: Id) -> PathBuf {
        let h = id.to_string();
        self.root.join("v1/objects").join(&h[..2]).join(&h[2..])
    }
    pub fn read(&self, id: Id, limit: usize) -> Result<Vec<u8>> {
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
        let path = self.path(id);
        ensure_dir(path.parent().unwrap())?;
        if path.exists() {
            if self.read(id, b.len())? != b {
                return Err(invalid("existing object corruption"));
            }
            return Ok(());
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
        let id = o.id()?;
        self.put(id, &b)?;
        Ok(id)
    }
    pub fn import_object(&self, id: Id, b: &[u8]) -> Result<Object> {
        let o = Object::decode(b, id)?;
        self.put(id, b)?;
        Ok(o)
    }
    pub fn put_data(&self, b: &[u8]) -> Result<Id> {
        if b.is_empty() || b.len() > MAX_CHUNK {
            return Err(invalid("chunk size limit"));
        }
        let id = data_id(b);
        self.put(id, b)?;
        Ok(id)
    }
    pub fn latest(&self) -> Result<Id> {
        parse_ref(&bounded_read(&self.root.join("v1/refs/latest"), 65)?)
    }
    pub fn pending(&self, id: Id) -> Result<()> {
        atomic_write(
            &self.root.join("private/pending").join(id.to_string()),
            format!("{id}\n").as_bytes(),
        )
    }
    pub fn clear_pending(&self, id: Id) -> Result<()> {
        let path = self.root.join("private/pending").join(id.to_string());
        match fs::remove_file(&path) {
            Ok(()) => sync_dir(path.parent().unwrap()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
    pub fn retain(&self, id: Id, content: bool) -> Result<()> {
        let dir = if content { "retained" } else { "import-roots" };
        atomic_write(
            &self.root.join("private").join(dir).join(id.to_string()),
            format!("{id}\n").as_bytes(),
        )
    }
    pub fn publish_ref(&self, id: Id) -> Result<()> {
        atomic_write(
            &self.root.join("private/retained").join(id.to_string()),
            format!("{id}\n").as_bytes(),
        )?;
        atomic_write(
            &self.root.join("v1/refs/latest"),
            format!("{id}\n").as_bytes(),
        )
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
        };
        let id = s.put_object(&o).unwrap();
        s.publish_ref(id).unwrap();
        assert_eq!(s.latest().unwrap(), id);
        assert_eq!(s.object(id).unwrap(), o);
    }
}
