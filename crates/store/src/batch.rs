use super::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

const LIMIT: usize = 2048;
/// Concurrent fsync streams; bounded so a flush cannot exhaust descriptors or threads.
fn fsync_workers() -> usize {
    std::thread::available_parallelism().map_or(8, |n| n.get().clamp(4, 16))
}
#[derive(Default)]
pub(super) struct Pending {
    objects: BTreeMap<Id, PathBuf>,
}
impl Drop for Pending {
    fn drop(&mut self) {
        for path in self.objects.values() {
            let _ = fs::remove_file(path);
        }
    }
}
impl Store {
    /// A bounded publishing batch. The caller must hold the store writer lock.
    /// References flush pending objects before becoming visible. Other Store handles
    /// keep their usual immediate durability; dropping the last batch handle discards staging.
    pub fn publication_batch(&self) -> Result<Self> {
        if self.db.is_some() || self.batch.is_some() || self.writer.is_some() {
            return Err(invalid("invalid publication batch backend"));
        }
        let mut s = self.clone();
        if s.packs.is_some() {
            s.writer = Some(Arc::new(Mutex::new(None)));
        } else {
            s.batch = Some(Arc::new(Mutex::new(Pending::default())));
        }
        Ok(s)
    }
    pub(super) fn pending_contains(&self, id: Id) -> Result<bool> {
        let Some(batch) = &self.batch else {
            return Ok(false);
        };
        Ok(batch
            .lock()
            .map_err(|_| invalid("publication batch poisoned"))?
            .objects
            .contains_key(&id))
    }
    pub(super) fn pending_read(&self, id: Id, limit: usize) -> Result<Option<Vec<u8>>> {
        let Some(batch) = &self.batch else {
            return Ok(None);
        };
        let pending = batch
            .lock()
            .map_err(|_| invalid("publication batch poisoned"))?;
        pending
            .objects
            .get(&id)
            .map(|path| bounded_read(path, limit))
            .transpose()
    }
    pub(super) fn batch_put(&self, id: Id, bytes: &[u8]) -> Result<()> {
        let batch = self.batch.as_ref().unwrap();
        let mut pending = batch
            .lock()
            .map_err(|_| invalid("publication batch poisoned"))?;
        if let Some(path) = pending.objects.get(&id) {
            return self
                .check_existing(
                    fs::symlink_metadata(path)?.len(),
                    || bounded_read(path, bytes.len()),
                    bytes,
                )
                .map_err(|_| invalid("pending object corruption"));
        }
        let path = self.path(id);
        if let Ok(meta) = fs::symlink_metadata(&path) {
            if !fs::symlink_metadata(path.parent().unwrap())?.is_dir() || !meta.is_file() {
                return Err(invalid("unsafe object prefix"));
            }
            return self.check_existing(meta.len(), || bounded_read(&path, bytes.len()), bytes);
        }
        let temp = self.root.join("private/tmp").join(unique());
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)?;
        // Register first so failed writes are also removed on drop.
        pending.objects.insert(id, temp);
        if let Err(e) = file.write_all(bytes) {
            if let Some(temp) = pending.objects.remove(&id) {
                let _ = fs::remove_file(temp);
            }
            return Err(e.into());
        }
        drop(file);
        if pending.objects.len() >= LIMIT {
            self.flush_pending(&mut pending)?;
        }
        Ok(())
    }
    pub fn flush_publication(&self) -> Result<()> {
        self.flush_pack()?;
        if let Some(batch) = &self.batch {
            let mut pending = batch
                .lock()
                .map_err(|_| invalid("publication batch poisoned"))?;
            self.flush_pending(&mut pending)?;
        }
        Ok(())
    }
    fn flush_pending(&self, pending: &mut Pending) -> Result<()> {
        if pending.objects.is_empty() {
            return Ok(());
        }
        let paths: Vec<_> = pending.objects.values().collect();
        // Submit a small fixed number of fsync streams together, allowing the
        // filesystem to coalesce journal commits. Every file is synced separately.
        sync_paths(&paths)?;
        let mut dirs = BTreeSet::new();
        for (id, temp) in &pending.objects {
            let path = self.path(*id);
            let dir = path.parent().unwrap();
            if !dir.exists() {
                fs::create_dir(dir)?;
            }
            if !fs::symlink_metadata(dir)?.is_dir() {
                return Err(invalid("unsafe object prefix"));
            }
            match install_noreplace(temp, &path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    let bytes = bounded_read(temp, MAX_CHUNK.max(MAX_METADATA))?;
                    if bounded_read(&path, bytes.len())? != bytes {
                        return Err(invalid("concurrent object corruption"));
                    }
                    fs::remove_file(temp)?;
                }
                Err(e) => return Err(e.into()),
            }
            dirs.insert(dir.to_owned());
        }
        // Installed temporaries no longer exist; staging removal needs no durability.
        pending.objects.clear();
        // Child entries first, then any newly created prefix directories. No root
        // reference can be published until this durability barrier completes.
        let dirs: Vec<_> = dirs.into_iter().collect();
        sync_paths(&dirs.iter().collect::<Vec<_>>())?;
        sync_dir(&self.root.join("v1/objects"))
    }
}

/// Move `from` to `to` unless `to` exists, in one step where the filesystem supports
/// `renameat2(RENAME_NOREPLACE)`; otherwise hardlink and unlink.
fn install_noreplace(from: &Path, to: &Path) -> std::io::Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let cstr = |p: &Path| {
        CString::new(p.as_os_str().as_bytes()).map_err(|_| std::io::ErrorKind::InvalidInput)
    };
    let (f, t) = (cstr(from)?, cstr(to)?);
    // SAFETY: both arguments are valid NUL-terminated paths relative to the CWD.
    let r = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            f.as_ptr(),
            libc::AT_FDCWD,
            t.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if r == 0 {
        return Ok(());
    }
    let e = std::io::Error::last_os_error();
    if !matches!(e.raw_os_error(), Some(libc::EINVAL | libc::ENOSYS)) {
        return Err(e);
    }
    fs::hard_link(from, to)?;
    fs::remove_file(from)
}

fn sync_paths(paths: &[&PathBuf]) -> Result<()> {
    if paths.is_empty() {
        return Ok(());
    }
    std::thread::scope(|scope| -> Result<()> {
        let mut workers = Vec::new();
        for group in paths.chunks(paths.len().div_ceil(fsync_workers())) {
            workers.push(scope.spawn(move || -> Result<()> {
                for path in group {
                    File::open(path)?.sync_all()?;
                }
                Ok(())
            }));
        }
        for worker in workers {
            worker
                .join()
                .map_err(|_| invalid("publication fsync worker panicked"))??;
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn snapshot(root: Id) -> Object {
        Object::Snapshot {
            root,
            params: Default::default(),
            hardlinks: false,
        }
    }
    #[test]
    fn publishing_flushes_objects_and_drop_discards_unpublished_staging() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let _lock = store.writer_lock().unwrap();
        let batch = store.publication_batch().unwrap();
        let data = batch.put_data(b"payload").unwrap();
        assert!(!store.path(data).exists());
        assert!(batch.contains(data).unwrap());
        assert!(!store.contains(data).unwrap());
        assert_eq!(batch.data(data, 7).unwrap(), b"payload");
        assert_eq!(batch.put_data(b"payload").unwrap(), data);
        let root = batch.put_object(&snapshot(data)).unwrap();
        batch.publish_ref(root).unwrap();
        assert_eq!(store.latest().unwrap(), root);
        assert_eq!(store.data(data, 7).unwrap(), b"payload");
        assert_eq!(store.object(root).unwrap(), snapshot(data));
        assert_eq!(
            fs::read_dir(store.root.join("private/tmp"))
                .unwrap()
                .count(),
            0
        );
        let abandoned = batch.put_data(b"abandoned").unwrap();
        drop(batch);
        assert!(!store.path(abandoned).exists());
        assert_eq!(store.latest().unwrap(), root);
        assert_eq!(
            fs::read_dir(store.root.join("private/tmp"))
                .unwrap()
                .count(),
            0
        );
    }
    #[test]
    fn flush_failure_never_advances_latest_or_replaces_objects() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let _lock = store.writer_lock().unwrap();
        let old = store.put_object(&snapshot(Id([1; 32]))).unwrap();
        store.publish_ref(old).unwrap();
        let batch = store.publication_batch().unwrap();
        let data = batch.put_data(b"new payload").unwrap();
        let root = batch.put_object(&snapshot(data)).unwrap();
        let path = store.path(data);
        ensure_dir(path.parent().unwrap()).unwrap();
        // Simulate a conflicting/corrupt immutable object appearing before install.
        fs::write(&path, b"conflict").unwrap();
        assert!(batch.publish_ref(root).is_err());
        assert_eq!(store.latest().unwrap(), old);
        assert_eq!(fs::read(&path).unwrap(), b"conflict");
        assert!(
            !store
                .root
                .join("private/retained")
                .join(root.to_string())
                .exists()
        );
        drop(batch);
        assert_eq!(
            fs::read_dir(store.root.join("private/tmp"))
                .unwrap()
                .count(),
            0
        );
        fs::remove_file(path).unwrap();
        let retry = store.publication_batch().unwrap();
        assert_eq!(retry.put_data(b"new payload").unwrap(), data);
        assert_eq!(retry.put_object(&snapshot(data)).unwrap(), root);
        retry.publish_ref(root).unwrap();
        assert_eq!(store.latest().unwrap(), root);
    }
    #[test]
    fn failed_file_sync_installs_nothing_and_keeps_latest() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let _lock = store.writer_lock().unwrap();
        let old = store.put_object(&snapshot(Id([1; 32]))).unwrap();
        store.publish_ref(old).unwrap();
        let batch = store.publication_batch().unwrap();
        let data = batch.put_data(b"new payload").unwrap();
        let root = batch.put_object(&snapshot(data)).unwrap();
        let temp = batch.batch.as_ref().unwrap().lock().unwrap().objects[&data].clone();
        fs::remove_file(temp).unwrap();
        assert!(batch.publish_ref(root).is_err());
        assert_eq!(store.latest().unwrap(), old);
        assert!(!store.path(data).exists());
        assert!(!store.path(root).exists());
        drop(batch);
        assert_eq!(
            fs::read_dir(store.root.join("private/tmp"))
                .unwrap()
                .count(),
            0
        );
    }

    #[test]
    fn staging_is_bounded_and_reuses_flushed_objects() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let _lock = store.writer_lock().unwrap();
        let batch = store.publication_batch().unwrap();
        let mut ids = Vec::new();
        for i in 0..=LIMIT {
            ids.push(batch.put_data(&(i as u64).to_le_bytes()).unwrap());
        }
        assert_eq!(
            fs::read_dir(store.root.join("private/tmp"))
                .unwrap()
                .count(),
            1
        );
        for (i, id) in ids.iter().take(LIMIT).enumerate() {
            assert_eq!(store.data(*id, 8).unwrap(), (i as u64).to_le_bytes());
        }
        assert_eq!(batch.put_data(&0u64.to_le_bytes()).unwrap(), ids[0]);
        batch.flush_publication().unwrap();
        assert!(store.path(ids[LIMIT]).is_file());
    }
}
